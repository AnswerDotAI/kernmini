use crate::{Error, ErrorKind, Result};
use mpsc::UnboundedSender;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader};
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;
use tokio::time;

type Pending = HashMap<u64, oneshot::Sender<Result<Value>>>;
struct DapState(Mutex<Result<(Pending, Vec<AbortHandle>)>>);

impl DapState {
    fn lock(&self) -> MutexGuard<'_, Result<(Pending, Vec<AbortHandle>)>> { self.0.lock().expect("DAP state lock poisoned") }

    fn fail(&self, error: Error) {
        let mut state = self.lock();
        if state.is_err() { return; }
        let Ok((pending, tasks)) = std::mem::replace(&mut *state, Err(error.clone())) else { return };
        drop(state);
        for (_, complete) in pending { let _ = complete.send(Err(error.clone())); }
        for handle in tasks { handle.abort(); }
    }
}

struct DapInner { outgoing: mpsc::Sender<Vec<u8>>, state: Arc<DapState>, next_seq: AtomicU64 }

impl Drop for DapInner { fn drop(&mut self) { self.state.fail(Error::closed("DAP client")); } }

#[derive(Clone)]
pub struct DapClient { inner: Arc<DapInner> }

pub struct DapRequest { seq: u64, result: oneshot::Receiver<Result<Value>>, state: Arc<DapState> }

impl DapClient {
    pub async fn connect(address: impl ToSocketAddrs) -> Result<(Self, mpsc::UnboundedReceiver<Value>)> {
        let (reader, writer) = TcpStream::connect(address).await?.into_split();
        let (outgoing, mut outgoing_rx) = mpsc::channel(64);
        let (events, event_rx) = mpsc::unbounded_channel();
        let state = Arc::new(DapState(Mutex::new(Ok((HashMap::new(), Vec::new())))));
        let (w_state, r_state) = (state.clone(), state.clone());
        let tasks = [
            tokio::spawn(async move {
                let err = write_messages(writer, &mut outgoing_rx).await.err().unwrap_or_else(|| Error::closed("DAP writer"));
                w_state.fail(err);
            }).abort_handle(), tokio::spawn(async move {
                let err = read_messages(reader, &r_state, events).await.err().unwrap_or_else(|| Error::closed("DAP reader"));
                r_state.fail(err);
            }).abort_handle(),
        ];
        match &mut *state.lock() { Ok((_, t)) => t.extend(tasks), Err(_) => tasks.iter().for_each(AbortHandle::abort) }
        Ok((Self { inner: Arc::new(DapInner { outgoing, state, next_seq: AtomicU64::new(1) }) }, event_rx))
    }

    fn request_sequence(&self, request: &mut Value) -> Result<u64> {
        let content = request.as_object_mut().ok_or_else(|| Error::new(ErrorKind::InvalidInput, "DAP request must be an object"))?;
        if let Some(seq) = content.get("seq").and_then(Value::as_u64).filter(|seq| *seq > 0) {
            let next = seq.checked_add(1).ok_or_else(|| Error::new(ErrorKind::InvalidInput, "DAP request sequence is too large"))?;
            self.inner.next_seq.fetch_max(next, Ordering::AcqRel);
            return Ok(seq);
        }
        let seq = self.inner.next_seq.fetch_add(1, Ordering::AcqRel);
        content.insert("seq".into(), Value::from(seq));
        Ok(seq)
    }

    pub async fn send(&self, mut request: Value) -> Result<DapRequest> {
        let seq = self.request_sequence(&mut request)?;
        let frame = encode_message(&request)?;
        let (complete, result) = oneshot::channel();
        {
            let mut state = self.inner.state.lock();
            let (pending, _) = state.as_mut().map_err(|e| e.clone())?;
            if pending.contains_key(&seq) { return Err(Error::new(ErrorKind::InvalidInput, format!("DAP request {seq} is already pending"))); }
            pending.insert(seq, complete);
        }
        let request = DapRequest { seq, result, state: self.inner.state.clone() };
        self.inner.outgoing.send(frame).await.map_err(|_| self.inner.state.lock().as_ref().err().cloned().unwrap_or_else(|| Error::closed("DAP connection")))?;
        Ok(request)
    }

    pub async fn request(&self, request: Value, timeout: Duration) -> Result<Value> { self.send(request).await?.wait(timeout).await }

    pub fn close(&self) { self.inner.state.fail(Error::closed("DAP client")); }
}

fn encode_message(message: &Value) -> Result<Vec<u8>> {
    let payload = serde_json::to_vec(message)?;
    let mut frame = format!("Content-Length: {}\r\n\r\n", payload.len()).into_bytes();
    frame.extend(payload);
    Ok(frame)
}

impl DapRequest {
    pub fn sequence(&self) -> u64 { self.seq }

    pub async fn wait(mut self, timeout: Duration) -> Result<Value> {
        match time::timeout(timeout, &mut self.result).await {
            Ok(Ok(result)) => result, Ok(Err(error)) => Err(Error::closed("DAP connection").caused_by(error)),
            Err(error) => Err(Error::new(ErrorKind::TimedOut, format!("waiting for DAP request {}", self.seq)).caused_by(error))
        }
    }
}

impl Drop for DapRequest {
    fn drop(&mut self) {
        self.result.close();
        if let Ok((pending, _)) = &mut *self.state.lock() && pending.get(&self.seq).is_some_and(oneshot::Sender::is_closed) { pending.remove(&self.seq); }
    }
}

async fn write_messages(mut writer: impl AsyncWrite + Unpin, outgoing: &mut mpsc::Receiver<Vec<u8>>) -> Result<()> {
    while let Some(frame) = outgoing.recv().await { writer.write_all(&frame).await?; }
    Ok(())
}

async fn read_message(reader: &mut (impl AsyncBufRead + Unpin)) -> Result<Value> {
    let mut content_length = None;
    loop {
        let mut header = String::new();
        if reader.read_line(&mut header).await? == 0 { return Err(Error::closed("DAP connection")); }
        if header == "\r\n" { break; }
        if let Some(value) = header.strip_prefix("Content-Length:") {
            content_length =
                Some(value.trim().parse::<usize>().map_err(|error| Error::new(ErrorKind::Protocol, "invalid DAP Content-Length").caused_by(error))?);
        }
    }
    let length = content_length.ok_or_else(|| Error::new(ErrorKind::Protocol, "DAP message has no Content-Length"))?;
    let mut payload = vec![0; length];
    reader.read_exact(&mut payload).await?;
    serde_json::from_slice(&payload).map_err(|error| Error::new(ErrorKind::Protocol, "invalid DAP JSON").caused_by(error))
}

async fn read_messages(reader: impl AsyncRead + Unpin, state: &DapState, events: UnboundedSender<Value>) -> Result<()> {
    let mut reader = BufReader::new(reader);
    loop {
        let message = read_message(&mut reader).await?;
        if message.get("type").and_then(Value::as_str) == Some("event") {
            let _ = events.send(message);
        } else if let Some(seq) = message.get("request_seq").and_then(Value::as_u64)
            && let Some(complete) = state.lock().as_mut().ok().and_then(|(p, _)| p.remove(&seq)) { let _ = complete.send(Ok(message)); }
    }
}
