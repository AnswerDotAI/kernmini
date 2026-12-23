use crate::{Error, ErrorKind, Result};
use async_trait::async_trait;
use mpsc::UnboundedSender;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::{Arc, Mutex};
use tokio::sync::{Notify, mpsc, oneshot};

#[derive(Clone, Debug)]
pub struct KernelInfo {
    pub implementation: String, pub implementation_version: String, pub banner: String, pub language_info: Value, pub supported_features: Vec<String>
}

#[derive(Clone, Debug)]
pub struct ExecuteRequest { pub code: String, pub silent: bool, pub store_history: bool, pub user_expressions: Value, pub allow_stdin: bool }

#[derive(Clone, Debug)]
pub struct CompleteRequest { pub code: String, pub cursor_pos: u64 }

#[derive(Clone, Debug)]
pub struct InspectRequest { pub code: String, pub cursor_pos: u64, pub detail_level: u64 }

#[derive(Clone, Debug)]
pub struct LanguageMessage { pub msg_type: String, pub content: Value, pub buffers: Vec<Vec<u8>> }

pub type DebugEventSender = Arc<dyn Fn(Value) + Send + Sync>;

#[derive(Clone, Debug, Deserialize)]
#[serde(from = "Value")]
pub struct LanguageError { pub ename: String, pub evalue: String, pub traceback: Vec<String> }

impl LanguageError {
    /// An error without a traceback.
    pub fn new(ename: impl Into<String>, evalue: impl ToString) -> Self { Self { ename: ename.into(), evalue: evalue.to_string(), traceback: vec![] } }
}

/// Fields that are missing, null or of another type take a default.
impl From<Value> for LanguageError {
    fn from(error: Value) -> Self {
        let traceback = error["traceback"].as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_owned).collect();
        Self { traceback, ..Self::new(error["ename"].as_str().unwrap_or("Error"), error["evalue"].as_str().unwrap_or("")) }
    }
}

/// Fields missing from serialized data take their defaults.
#[derive(Clone, Debug, Deserialize)]
#[serde(default)]
pub struct ExecuteOutcome {
    pub result: Option<Value>, pub result_metadata: Value, pub error: Option<LanguageError>, pub user_expressions: Value, pub payload: Value
}

impl Default for ExecuteOutcome {
    fn default() -> Self { Self { result: None, result_metadata: json!({}), error: None, user_expressions: json!({}), payload: json!([]) } }
}

#[derive(Clone, Debug)]
pub enum LanguageEvent {
    Stream { name: String, text: String }, Message { msg_type: String, content: Value, metadata: Value, identity: Option<Vec<u8>>, buffers: Vec<Vec<u8>> }
}

pub(crate) enum ContextMessage {
    Event(LanguageEvent), Flush(oneshot::Sender<()>), Input { prompt: String, password: bool, complete: SyncSender<Result<String>> }
}

pub(crate) enum SessionCommand {
    Open { client_session: String, subshell_id: Option<String>, complete: SyncSender<Result<String>> },
    Close { client_session: String, subshell_id: String, delete: bool, complete: SyncSender<Result<()>> },
}

pub type InterruptHandler = Arc<dyn Fn() -> Result<()> + Send + Sync>;

/// The interrupt requests for one execution. Every request calls the registered handler, not just the first.
#[derive(Clone, Default)]
pub struct ExecutionInterrupt { requested: Arc<AtomicBool>, handler: Arc<Mutex<Option<InterruptHandler>>>, changed: Arc<Notify> }

impl ExecutionInterrupt {
    pub fn request(&self) -> Result<bool> {
        let (first, handler) = {
            let handler = self.handler.lock().expect("execution interrupt lock poisoned");
            (!self.requested.swap(true, Ordering::AcqRel), handler.clone())
        };
        self.changed.notify_waiters();
        if let Some(handler) = handler { handler()? }
        Ok(first)
    }

    pub fn requested(&self) -> bool { self.requested.load(Ordering::Acquire) }

    pub(crate) async fn cancelled(&self) {
        let notified = self.changed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.requested() { notified.await }
    }

    pub fn set_handler(&self, handler: InterruptHandler) -> Result<()> {
        let requested = {
            let mut registered = self.handler.lock().expect("execution interrupt lock poisoned");
            if registered.is_some() { return Err(Error::new(ErrorKind::InvalidInput, "execution interrupt handler already registered")); }
            *registered = Some(handler.clone());
            self.requested()
        };
        if requested { handler()? }
        Ok(())
    }
}

#[derive(Clone)]
pub struct ExecutionContext {
    events: mpsc::Sender<ContextMessage>, interrupt: ExecutionInterrupt, subshells: Option<Arc<SubshellAccess>>, parent: Arc<Value>, allow_stdin: bool,
    execution_count: u64
}

struct SubshellAccess { client_session: String, commands: UnboundedSender<SessionCommand> }

impl ExecutionContext {
    pub(crate) fn new(
        events: mpsc::Sender<ContextMessage>, interrupt: ExecutionInterrupt, subshells: Option<(String, UnboundedSender<SessionCommand>)>, parent: Value,
        allow_stdin: bool, execution_count: u64) -> Self {
        Self { events, interrupt, subshells: subshells.map(|(client_session, commands)| Arc::new(SubshellAccess { client_session, commands })),
            parent: Arc::new(parent), allow_stdin, execution_count }
    }

    pub async fn emit(&self, event: LanguageEvent) -> Result<()> { self.events.send(ContextMessage::Event(event)).await?; Ok(()) }

    pub fn emit_blocking(&self, event: LanguageEvent) -> Result<()> { self.events.blocking_send(ContextMessage::Event(event))?; Ok(()) }

    pub fn input(&self, prompt: impl Into<String>, password: bool) -> Result<String> {
        if !self.allow_stdin { return Err(Error::new(ErrorKind::Unavailable, "input is unavailable in this execution")); }
        if self.interrupted() { return Err(Error::interrupted()); }
        let (complete, result) = std::sync::mpsc::sync_channel(1);
        self.events.blocking_send(ContextMessage::Input { prompt: prompt.into(), password, complete })?;
        result.recv()?
    }

    pub fn open_subshell(&self, subshell_id: Option<String>) -> Result<String> {
        let access = self.subshells.as_ref().ok_or_else(|| Error::new(ErrorKind::Unavailable, "subshells are not available"))?;
        let (complete, result) = std::sync::mpsc::sync_channel(1);
        access.commands.send(SessionCommand::Open { client_session: access.client_session.clone(), subshell_id, complete })?;
        result.recv()?
    }

    pub fn close_subshell(&self, subshell_id: String, delete: bool) -> Result<()> {
        let access = self.subshells.as_ref().ok_or_else(|| Error::new(ErrorKind::Unavailable, "subshells are not available"))?;
        let (complete, result) = std::sync::mpsc::sync_channel(1);
        access.commands.send(SessionCommand::Close { client_session: access.client_session.clone(), subshell_id, delete, complete })?;
        result.recv()?
    }

    /// This execution's count. kernmini keeps one count for each session, numbered as IPython numbers them.
    pub fn execution_count(&self) -> u64 { self.execution_count }
    pub fn parent(&self) -> Value { self.parent.as_ref().clone() }
    pub fn metadata(&self) -> &Value { &self.parent["metadata"] }

    pub fn interrupted(&self) -> bool { self.interrupt.requested() }

    pub fn set_interrupt_handler(&self, handler: InterruptHandler) -> Result<()> { self.interrupt.set_handler(handler) }

    pub(crate) async fn flush(&self) -> Result<()> {
        let (send, receive) = oneshot::channel();
        self.events.send(ContextMessage::Flush(send)).await?;
        Ok(receive.await?)
    }
}

#[async_trait]
pub trait LanguageSession: Clone + Send + Sync + 'static {
    fn kernel_info(&self) -> Result<KernelInfo>;
    fn supports_debugger(&self) -> bool { false }
    fn set_debug_sender(&self, _sender: DebugEventSender) -> Result<()> { Ok(()) }
    /// Takes the kernel's parentless context, for messages sent outside any execution.
    fn set_kernel_context(&self, _context: ExecutionContext) -> Result<()> { Ok(()) }
    async fn execute(&self, request: ExecuteRequest, context: ExecutionContext) -> Result<ExecuteOutcome>;
    async fn complete(&self, request: CompleteRequest) -> Result<Value> { Ok(reply_defaults::complete(request.cursor_pos)) }
    async fn inspect(&self, _request: InspectRequest) -> Result<Value> { Ok(reply_defaults::inspect()) }
    async fn is_complete(&self, _code: String) -> Result<Value> { Ok(reply_defaults::is_complete()) }
    async fn history(&self, _request: Value) -> Result<Value> { Ok(reply_defaults::history()) }
    async fn comm_info(&self, _request: Value) -> Result<Value> { Ok(reply_defaults::comm_info()) }
    async fn debug(&self, _request: Value) -> Result<Value> { Ok(reply_defaults::debug()) }
    async fn message(&self, _message: LanguageMessage, _context: ExecutionContext) -> Result<()> { Ok(()) }
    async fn set_env(&self, _env: HashMap<String, Option<String>>) -> Result<()> { Err(Error::new(ErrorKind::Unavailable, "set_env is not supported")) }
    async fn shutdown(&self) -> Result<()> { Ok(()) }
}

/// Protocol replies for optional language services which an adapter does not provide.
pub mod reply_defaults {
    use serde_json::{Value, json};

    pub fn complete(cursor_pos: u64) -> Value { json!({"status": "ok", "matches": [], "cursor_start": cursor_pos, "cursor_end": cursor_pos, "metadata": {}}) }
    pub fn inspect() -> Value { json!({"status": "ok", "found": false, "data": {}, "metadata": {}}) }
    pub fn is_complete() -> Value { json!({"status": "unknown"}) }
    pub fn history() -> Value { json!({"status": "ok", "history": []}) }
    pub fn comm_info() -> Value { json!({"status": "ok", "comms": {}}) }
    pub fn debug() -> Value { json!({"response": {"success": false, "message": "debugger not supported"}, "events": []}) }
}

#[async_trait]
pub trait Language: Send + Sync + 'static {
    type Session: LanguageSession;
    fn parent(&self) -> Self::Session;
    fn supports_children(&self) -> bool { false }
    async fn create_child(&self) -> Result<Self::Session>;
}

/// A session alone is a language with that one session and no subshells.
#[async_trait]
impl<S: LanguageSession> Language for S {
    type Session = S;
    fn parent(&self) -> S { self.clone() }
    async fn create_child(&self) -> Result<S> { Err(Error::new(ErrorKind::Unavailable, "subshells are not supported")) }
}
