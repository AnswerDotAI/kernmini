use crate::Result;
use crate::wire::{Message, Session};
use crate::{Error, ErrorKind, WireError};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, mpsc, watch};
use tokio::task::JoinSet;
use zmtpmini::{Incoming, Peer, PeerWriter};

/// The largest frame a client may send, such as a cell's code: 1 GiB. A larger frame breaks the connection it arrives on.
const MAX_FRAME: usize = 1 << 30;

/// The replies to one client connection, known by its `identity`. Concurrent sends are serialized. The connection owns the writer, so it closes even if requests are still queued.
#[derive(Clone)]
pub struct ReplySink { pub identity: Bytes, writer: Weak<PeerWriter>, closed: watch::Receiver<Option<Error>> }

impl ReplySink {
    pub async fn send(&self, frames: Vec<Bytes>) -> Result<()> {
        let Some(writer) = self.writer.upgrade() else { return Err(self.closed().await) };
        tokio::select! {
            biased;
            error = self.closed() => Err(error),
            result = writer.send(frames) => Ok(result?),
        }
    }

    /// Waits for the connection to end and returns why.
    pub async fn closed(&self) -> Error {
        let ended = self.closed.clone().wait_for(Option::is_some).await.ok().and_then(|error| error.clone());
        ended.unwrap_or_else(|| Error::closed("router peer"))
    }
}

/// The connected peers by client identity.
#[derive(Clone, Default)]
pub struct RouterPeers(watch::Sender<HashMap<Bytes, ReplySink>>);

impl RouterPeers {
    fn insert(&self, reply: ReplySink) { self.0.send_modify(|peers| { peers.insert(reply.identity.clone(), reply); }); }

    fn remove(&self, reply: &ReplySink) { self.0.send_modify(|peers| peers.retain(|_, peer| !peer.writer.ptr_eq(&reply.writer))); }

    pub async fn wait(&self, identity: &Bytes) -> ReplySink {
        self.0.subscribe().wait_for(|peers| peers.contains_key(identity)).await.expect("self holds the sender")[identity].clone()
    }
}

pub struct Inbound { pub message: Message, pub reply: ReplySink }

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

pub async fn serve_router(listener: TcpListener, session: Session, incoming: mpsc::Sender<Inbound>, peers: RouterPeers) -> Result<()> {
    accept(listener, "router", |stream| router_peer(stream, session.clone(), incoming.clone(), peers.clone())).await
}

async fn router_peer(stream: TcpStream, session: Session, incoming: mpsc::Sender<Inbound>, peers: RouterPeers) -> Result<()> {
    let peer = Peer::router(stream).await?.with_max_frame(MAX_FRAME);
    let identity = Bytes::copy_from_slice(peer.identity().unwrap_or_default());
    let (mut reader, writer) = peer.split();
    let writer = Arc::new(writer);
    let (ended, closed) = watch::channel(None);
    let reply = ReplySink { identity, writer: Arc::downgrade(&writer), closed };
    peers.insert(reply.clone());
    let result: Result<()> = async {
        loop {
            let message = match session.decode(reader.recv_message().await?) { Err(WireError::DuplicateSignature) => continue, decoded => decoded? };
            incoming.send(Inbound { message, reply: reply.clone() }).await?;
        }
    }.await;
    ended.send_replace(result.clone().err());
    peers.remove(&reply);
    result
}

#[derive(Clone)]
pub struct Iopub { peers: Arc<Mutex<Vec<mpsc::Sender<Vec<Bytes>>>>>, session: Session, capacity: usize }

impl Iopub {
    pub fn new(session: Session, capacity: usize) -> Self { Self { peers: Arc::new(Mutex::new(vec![])), session, capacity } }

    pub async fn publish(&self, message: Message) -> Result<()> {
        let frames = self.session.encode(&message)?;
        let mut peers = self.peers.lock().await;
        for peer in peers.iter() { let _ = peer.send(frames.clone()).await; }
        peers.retain(|peer| !peer.is_closed());
        Ok(())
    }

    pub async fn serve(self, listener: TcpListener) -> Result<()> { accept(listener, "iopub", |stream| self.clone().peer(stream)).await }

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
                        let mut welcome = self.session.message("iopub_welcome", serde_json::json!({"subscription": subscription}), None);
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

pub async fn serve_heartbeat(listener: TcpListener) -> Result<()> {
    accept(listener, "heartbeat", |stream| async move {
        let (mut reader, writer) = Peer::reply(stream).await?.with_max_frame(MAX_FRAME).split();
        loop { writer.send(reader.recv_message().await?).await?; }
    }).await
}
