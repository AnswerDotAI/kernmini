use crate::wire::{Message, Session};
use crate::{ConnectionInfo, Error, ErrorKind, Result, WireError};
use bytes::Bytes;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{self, Arc, Weak};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, mpsc, oneshot, watch};
use tokio::task::JoinSet;
use zmtpmini::{Incoming, Peer, PeerWriter};

/// The largest frame a client may send, such as a cell's code: 1 GiB. A larger frame breaks the connection it arrives on.
const MAX_FRAME: usize = 1 << 30;

/// The replies to one client connection, known by its `identity`. Concurrent sends are serialized. The connection owns the writer, so it closes even if requests are still queued.
#[derive(Clone)]
pub(crate) struct ReplySink { pub identity: Bytes, writer: Weak<PeerWriter>, closed: watch::Receiver<Option<Error>> }

impl ReplySink {
    pub(crate) async fn send(&self, frames: Vec<Bytes>) -> Result<()> {
        let Some(writer) = self.writer.upgrade() else { return Err(self.closed().await) };
        tokio::select! {
            biased;
            error = self.closed() => Err(error),
            result = writer.send(frames) => Ok(result?),
        }
    }

    /// Waits for the connection to end and returns why.
    async fn closed(&self) -> Error {
        let ended = self.closed.clone().wait_for(Option::is_some).await.ok().and_then(|error| error.clone());
        ended.unwrap_or_else(|| Error::closed("router peer"))
    }
}

pub(crate) struct Inbound { pub message: Message, pub reply: ReplySink }

struct PendingInput { msg_id: String, identity: Bytes, complete: oneshot::Sender<String> }

#[derive(Clone)]
pub(crate) struct Stdin { peers: watch::Sender<HashMap<Bytes, ReplySink>>, pending: Arc<sync::Mutex<Vec<PendingInput>>>, session: Session }

impl Stdin {
    fn new(session: Session) -> Self { Self { peers: watch::Sender::default(), pending: Arc::new(sync::Mutex::new(vec![])), session } }

    fn deliver(&self, identity: &Bytes, message: Message) {
        if message.msg_type() != "input_reply" { return; }
        let parent = message.parent_id().unwrap_or("");
        let value = message.content.get("value").and_then(Value::as_str).unwrap_or("").to_owned();
        let mut pending = self.pending.lock().expect("stdin pending lock poisoned");
        pending.retain(|p| !p.complete.is_closed());
        let index = pending.iter().position(|p| p.msg_id == parent).or_else(|| pending.iter().position(|p| p.identity == *identity));
        if let Some(index) = index { let _ = pending.remove(index).complete.send(value); }
    }

    pub(crate) async fn request(&self, identity: &Bytes, parent: &Message, prompt: String, password: bool) -> Result<String> {
        let message = self.session.message("input_request", json!({"prompt": prompt, "password": password}), Some(parent));
        let frames = self.session.encode(&message)?;
        let peer = self.peers.subscribe().wait_for(|peers| peers.contains_key(identity)).await.expect("self holds the sender")[identity].clone();
        let (complete, result) = oneshot::channel();
        {
            let mut pending = self.pending.lock().expect("stdin pending lock poisoned");
            pending.retain(|p| !p.complete.is_closed());
            pending.push(PendingInput { msg_id: message.msg_id().to_owned(), identity: identity.clone(), complete });
        }
        peer.send(frames).await.map_err(|error| error.context("waiting for stdin"))?;
        tokio::select! {
            biased;
            result = result => Ok(result?),
            error = peer.closed() => Err(error.context("waiting for stdin")),
        }
    }
}

#[derive(Clone)]
enum RouterSink { Channel(mpsc::Sender<Inbound>), Stdin(Stdin) }

/// Runs `peer` for each connection until the listener fails.
async fn accept<F: Future<Output = Result<()>> + Send + 'static>(listener: TcpListener, channel: &str, peer: impl Fn(TcpStream) -> F) -> Result<()> {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            stream = listener.accept() => { connections.spawn(peer(stream?.0)); }
            Some(result) = connections.join_next() => {
                if let Err(error) = result? && error.kind() != ErrorKind::Closed { eprintln!("{channel} peer ended: {error}"); }
            }
        }
    }
}

async fn serve_router(listener: TcpListener, session: Session, sink: RouterSink) -> Result<()> {
    accept(listener, "router", |stream| router_peer(stream, session.clone(), sink.clone())).await
}

async fn router_peer(stream: TcpStream, session: Session, sink: RouterSink) -> Result<()> {
    let peer = Peer::router(stream).await?.with_max_frame(MAX_FRAME);
    let identity = Bytes::copy_from_slice(peer.identity().unwrap_or_default());
    let (mut reader, writer) = peer.split();
    let writer = Arc::new(writer);
    let (ended, closed) = watch::channel(None);
    let reply = ReplySink { identity, writer: Arc::downgrade(&writer), closed };
    if let RouterSink::Stdin(stdin) = &sink { stdin.peers.send_modify(|peers| { peers.insert(reply.identity.clone(), reply.clone()); }); }
    let result: Result<()> = async {
        loop {
            let message = match session.decode(reader.recv_message().await?) { Err(WireError::DuplicateSignature) => continue, decoded => decoded? };
            match &sink {
                RouterSink::Channel(incoming) => incoming.send(Inbound { message, reply: reply.clone() }).await?,
                RouterSink::Stdin(stdin) => stdin.deliver(&reply.identity, message),
            }
        }
    }.await;
    ended.send_replace(result.clone().err());
    if let RouterSink::Stdin(stdin) = &sink { stdin.peers.send_modify(|peers| peers.retain(|_, p| !p.writer.ptr_eq(&reply.writer))); }
    result
}

#[derive(Clone)]
pub(crate) struct Iopub { peers: Arc<Mutex<Vec<mpsc::Sender<Vec<Bytes>>>>>, session: Session, capacity: usize }

impl Iopub {
    fn new(session: Session, capacity: usize) -> Self { Self { peers: Arc::new(Mutex::new(vec![])), session, capacity } }

    pub(crate) async fn publish(&self, message: Message) -> Result<()> {
        let frames = self.session.encode(&message)?;
        let mut peers = self.peers.lock().await;
        for peer in peers.iter() { let _ = peer.send(frames.clone()).await; }
        peers.retain(|peer| !peer.is_closed());
        Ok(())
    }

    async fn serve(self, listener: TcpListener) -> Result<()> { accept(listener, "iopub", |stream| self.clone().peer(stream)).await }

    async fn peer(self, stream: TcpStream) -> Result<()> {
        let peer = Peer::xpublisher(stream).await?.with_max_frame(MAX_FRAME);
        let (mut reader, writer) = peer.split();
        let (send, mut outgoing) = mpsc::channel::<Vec<Bytes>>(self.capacity);
        self.peers.lock().await.push(send);
        loop {
            tokio::select! {
                event = reader.recv() => match event? {
                    Incoming::Subscribe(topic) => {
                        let subscription = String::from_utf8_lossy(&topic).into_owned();
                        let mut welcome = self.session.message("iopub_welcome", json!({"subscription": subscription}), None);
                        if !topic.is_empty() { welcome.identities.push(topic) }
                        writer.send(self.session.encode(&welcome)?).await?;
                    }
                    Incoming::Cancel(_) => {}
                    Incoming::Message(_) => return Err(Error::new(ErrorKind::Protocol, "unexpected message on IOPub peer")),
                },
                outgoing = outgoing.recv() => match outgoing {
                    Some(frames) => writer.send(frames).await?,
                    None => return Ok(()),
                }
            }
        }
    }
}

async fn serve_heartbeat(listener: TcpListener) -> Result<()> {
    accept(listener, "heartbeat", |stream| async move {
        let (mut reader, writer) = Peer::reply(stream).await?.with_max_frame(MAX_FRAME).split();
        loop { writer.send(reader.recv_message().await?).await?; }
    }).await
}

pub(crate) struct Transport {
    pub shell: mpsc::Receiver<Inbound>, pub control: mpsc::Receiver<Inbound>, pub iopub: Iopub, pub stdin: Stdin, pub servers: JoinSet<Result<()>>
}

impl Transport {
    pub(crate) async fn bind(connection: &ConnectionInfo, session: &Session, iopub_capacity: usize) -> Result<Self> {
        let bind = |port| async move { TcpListener::bind(connection.address(port)?).await.map_err(Error::from) };
        let (shell_l, control_l, stdin_l, iopub_l, hb_l) = (bind(connection.shell_port).await?, bind(connection.control_port).await?,
            bind(connection.stdin_port).await?, bind(connection.iopub_port).await?, bind(connection.hb_port).await?);
        let (shell_send, shell) = mpsc::channel(256);
        let (control_send, control) = mpsc::channel(64);
        let iopub = Iopub::new(session.clone(), iopub_capacity);
        let stdin = Stdin::new(session.clone());
        let mut servers = JoinSet::new();
        servers.spawn(serve_router(shell_l, session.clone(), RouterSink::Channel(shell_send)));
        servers.spawn(serve_router(control_l, session.clone(), RouterSink::Channel(control_send)));
        servers.spawn(serve_router(stdin_l, session.clone(), RouterSink::Stdin(stdin.clone())));
        servers.spawn(iopub.clone().serve(iopub_l));
        servers.spawn(serve_heartbeat(hb_l));
        Ok(Self { shell, control, iopub, stdin, servers })
    }
}
