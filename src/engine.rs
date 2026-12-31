use crate::Result;
use crate::language::{
    CompleteRequest, ContextMessage, ExecuteRequest, ExecutionContext, ExecutionInterrupt, InspectRequest, Language, LanguageError, LanguageEvent,
    LanguageMessage, LanguageSession, SessionCommand, SubshellAccess, reply_defaults,
};
use crate::transport::{Inbound, Iopub, Stdin, Transport};
use crate::wire::{Message, Session};
use crate::{ConnectionInfo, Error, ErrorKind};
use bytes::Bytes;
use mpsc::UnboundedSender;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap};
use std::future::{Future, poll_fn};
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use std::{env, future, mem};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time;
use tokio::time::Instant;

#[cfg(unix)]
async fn termination_signal() {
    let mut signal = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("install SIGTERM handler");
    signal.recv().await;
}

#[cfg(not(unix))]
async fn termination_signal() { future::pending().await }

#[derive(Clone, Default)]
pub struct KernelInterrupter { notify: Arc<Notify> }

impl KernelInterrupter {
    pub fn interrupt(&self) { self.notify.notify_one() }
    async fn notified(&self) { self.notify.notified().await }
}

#[derive(Clone, Copy)]
struct KernelConfig { iopub_capacity: usize, hold_timeout: Duration }

impl KernelConfig {
    fn from_env() -> Self {
        let iopub_capacity = env::var("KERNMINI_IOPUB_QMAX").ok().and_then(|value| value.parse().ok()).unwrap_or(10_000).max(1);
        let hold_seconds = env::var("KERNMINI_HOLD_TIMEOUT").ok().and_then(|value| value.parse::<f64>().ok()).filter(|value| value.is_finite() && *value >= 0.0)
            .unwrap_or(3600.0);
        Self { iopub_capacity, hold_timeout: Duration::from_secs_f64(hold_seconds) }
    }
}

#[derive(Clone)]
struct KernelServices {
    iopub: Iopub, stdin: Stdin, session: Session, connection: Arc<Value>, supports_subshells: bool, config: KernelConfig,
    subshells: UnboundedSender<SessionCommand>, failures: UnboundedSender<Error>
}

impl KernelServices {
    async fn publish(&self, parent: &Message, msg_type: &str, content: Value) -> Result<()> {
        self.iopub.publish(self.session.message(msg_type, content, Some(parent))).await
    }

    async fn status(&self, parent: &Message, state: &str) -> Result<()> { self.publish(parent, "status", json!({"execution_state": state})).await }

    /// Replies to `inbound`, attaching `metadata`. The request's message type names the reply's.
    async fn send_reply(&self, inbound: &Inbound, content: Value, metadata: Map<String, Value>) -> Result<()> {
        let request = &inbound.message;
        let mut reply = self.session.reply(request, &request.msg_type().replace("_request", "_reply"), content);
        reply.metadata = metadata;
        if let Err(error) = inbound.reply.send(self.session.encode(&reply)?).await && error.kind() != ErrorKind::Closed {
            eprintln!("reply to disconnected client failed: {error}");
        }
        Ok(())
    }

    /// Replies to `inbound`. The request's message type names the reply's.
    async fn reply(&self, inbound: &Inbound, content: Value) -> Result<()> { self.send_reply(inbound, content, Map::new()).await }

    /// Replies to `inbound` with `error` and the other fields its message type requires. An execution's error also goes to IOPub.
    async fn reply_error(&self, inbound: &Inbound, execution_count: u64, error: LanguageError, metadata: Map<String, Value>) -> Result<()> {
        let request = &inbound.message;
        let error = json!(error);
        let mut content = match request.msg_type() {
            "execute_request" => {
                self.publish(request, "error", error.clone()).await?;
                json!({"execution_count": execution_count, "user_expressions": {}, "payload": []})
            }
            "complete_request" => reply_defaults::complete(0),
            "inspect_request" => reply_defaults::inspect(),
            "history_request" => reply_defaults::history(),
            _ => json!({}),
        };
        content["status"] = json!("error");
        if let (Value::Object(content), Value::Object(error)) = (&mut content, error) { content.extend(error); }
        self.send_reply(inbound, content, metadata).await
    }

    /// Answers a request that never reaches the language.
    async fn reject(&self, inbound: &Inbound, execution_count: u64, error: LanguageError) -> Result<()> {
        let request = &inbound.message;
        if !request.msg_type().ends_with("_request") { return Ok(()); }
        self.status(request, "busy").await?;
        self.reply_error(inbound, execution_count, error, Map::new()).await?;
        self.status(request, "idle").await
    }

    /// Ends a request that failed after its busy status.
    async fn report_failure(&self, inbound: &Inbound, execution_count: u64, error: &Error) -> Result<()> {
        let request = &inbound.message;
        if request.msg_type().ends_with("_request") {
            let ename = if error.kind() == ErrorKind::Interrupted { "KeyboardInterrupt" } else { "KernelError" };
            self.reply_error(inbound, execution_count, LanguageError::new(ename, error), Map::new()).await?;
        } else { eprintln!("{} failed: {error}", request.msg_type()); }
        self.status(request, "idle").await
    }

    /// Reports an execution as busy, then publishes its input unless it's silent.
    async fn start_execution(&self, request: &Message, execute: &ExecuteRequest, execution_count: u64) -> Result<()> {
        self.status(request, "busy").await?;
        if !execute.silent { self.publish(request, "execute_input", json!({"code": execute.code, "execution_count": execution_count})).await?; }
        Ok(())
    }

    /// The context for messages with parent `request`. An execution passes its client's `identity`, which lets it use stdin and subshells.
    fn output_context(
        &self, request: &Message, identity: Option<Bytes>, silent: bool, interrupt: ExecutionInterrupt, execution_count: u64) -> ExecutionContext {
        let (events, output) = mpsc::channel(self.config.iopub_capacity);
        let client_session = request.session().unwrap_or("").to_owned();
        let subshells = identity.is_some().then(|| Arc::new(SubshellAccess { client_session, commands: self.subshells.clone() }));
        let parent = Arc::new(json!({
            "header": request.header, "parent_header": request.parent_header,
            "metadata": request.metadata, "content": request.content,
        }));
        let stdin = identity.filter(|_| request.content["allow_stdin"].as_bool().unwrap_or(true));
        let context = ExecutionContext { events, interrupt: interrupt.clone(), subshells, parent, stdin, execution_count };
        let (services, request) = (self.clone(), request.clone());
        self.background(async move { services.publish_output(output, &request, silent, &interrupt).await });
        context
    }

    /// Handles what a context sends, until its last clone goes. Joins consecutive text on one stream into a single message.
    async fn publish_output(&self, mut output: mpsc::Receiver<ContextMessage>, request: &Message, silent: bool, interrupt: &ExecutionInterrupt) -> Result<()> {
        let mut batch = vec![];
        while output.recv_many(&mut batch, self.config.iopub_capacity).await != 0 {
            let mut messages = batch.drain(..).peekable();
            while let Some(message) = messages.next() {
                match message {
                    ContextMessage::Event(_) if silent => {}
                    ContextMessage::Event(LanguageEvent::Stream { name, mut text }) => {
                        let same = |next: &ContextMessage| matches!(next, ContextMessage::Event(LanguageEvent::Stream { name: next, .. }) if *next == name);
                        while let Some(ContextMessage::Event(LanguageEvent::Stream { text: next, .. })) = messages.next_if(same) { text.push_str(&next); }
                        self.publish(request, "stream", json!({"name": name, "text": text})).await?;
                    }
                    ContextMessage::Event(LanguageEvent::Message { msg_type, content, metadata, identity, buffers }) => {
                        let mut message = self.session.message(&msg_type, content, Some(request));
                        message.metadata = metadata.as_object().cloned().unwrap_or_default();
                        message.identities.extend(identity.map(Bytes::from));
                        message.buffers = buffers.into_iter().map(Bytes::from).collect();
                        self.iopub.publish(message).await?;
                    }
                    ContextMessage::Flush(complete) => { let _ = complete.send(()); }
                    ContextMessage::Input { identity, prompt, password, complete } => {
                        let _ = complete.send(interrupt.run_until_cancelled(self.stdin.request(&identity, request, prompt, password)).await);
                    }
                }
            }
        }
        Ok(())
    }

    /// Queue requests immediately. A child factory may run on a loop occupied by a sibling that the router needs to interrupt.
    fn spawn_shell<S: LanguageSession>(&self, start: impl Future<Output = Result<S>> + Send + 'static) -> ShellHandle {
        let (incoming, mut requests) = mpsc::channel(256);
        let (controls, shell_controls) = mpsc::channel(64);
        let (started, ready) = watch::channel(None);
        let shared = self.clone();
        let task = tokio::spawn(async move {
            let language = match start.await {
                Ok(session) => session,
                Err(error) => {
                    requests.close();
                    started.send_replace(Some(Err(error.clone())));
                    while let Some(inbound) = requests.recv().await { shared.reject(&inbound, 0, LanguageError::new("SubshellCreationError", &error)).await?; }
                    return Ok(());
                }
            };
            started.send_replace(Some(Ok(())));
            let services = ShellServices { language, shared };
            Shell { services, incoming: requests, controls: shell_controls, queue: BinaryHeap::new(), order: 0, held: None, active: None, pending_shell: None,
                stopping: false, execution_count: 0 }.run().await
        });
        ShellHandle { incoming, controls, task, ready }
    }

    /// Runs `task` until it ends or the kernel does. An error from it ends the kernel.
    fn background(&self, task: impl Future<Output = Result<()>> + Send + 'static) {
        let failures = self.failures.clone();
        tokio::spawn(async move {
            tokio::select! {
                result = task => if let Err(error) = result { let _ = failures.send(error); },
                _ = failures.closed() => {},
            }
        });
    }

    /// Runs `reply` in the background and sends its JSON content to `inbound`.
    fn reply_after(&self, inbound: Inbound, reply: impl Future<Output = Result<Value>> + Send + 'static) {
        let services = self.clone();
        self.background(async move { let content = reply.await?; services.reply(&inbound, content).await });
    }

    fn spawn_serial<L, F, Fut>(&self, parent: L, handle: F) -> UnboundedSender<Inbound> where L: LanguageSession,
        F: Fn(L, KernelServices, Inbound) -> Fut + Send + 'static, Fut: Future<Output = Result<()>> + Send + 'static {
        let (send, mut requests) = mpsc::unbounded_channel();
        let services = self.clone();
        self.background(async move { while let Some(inbound) = requests.recv().await { handle(parent.clone(), services.clone(), inbound).await?; } Ok(()) });
        send
    }
}

#[derive(Clone)]
struct ShellServices<L> { language: L, shared: KernelServices }

fn missing_fields(request: &Message) -> Vec<&'static str> {
    let required: &[&str] = match request.msg_type() {
        "execute_request" | "is_complete_request" => &["code"], "complete_request" | "inspect_request" => &["code", "cursor_pos"],
        "history_request" => &["hist_access_type"], _ => &[]
    };
    required.iter().copied().filter(|key| request.content.get(*key).is_none()).collect()
}

/// The execute request in `content`, with the protocol's defaults for missing fields.
fn execute_request(content: &Value) -> ExecuteRequest {
    let silent = content["silent"].as_bool().unwrap_or(false);
    ExecuteRequest { code: content["code"].as_str().unwrap_or("").to_owned(), silent,
        store_history: !silent && content["store_history"].as_bool().unwrap_or(true),
        user_expressions: content.get("user_expressions").cloned().unwrap_or_else(|| json!({})), allow_stdin: content["allow_stdin"].as_bool().unwrap_or(true) }
}

fn shutdown_reply(content: &Value) -> Value { json!({"status": "ok", "restart": content["restart"].as_bool().unwrap_or(false)}) }

struct QueueItem { priority: f64, order: u64, inbound: Inbound }

impl PartialEq for QueueItem { fn eq(&self, other: &Self) -> bool { self.priority == other.priority && self.order == other.order } }

impl Eq for QueueItem {}

impl PartialOrd for QueueItem { fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) } }

impl Ord for QueueItem {
    fn cmp(&self, other: &Self) -> Ordering { self.priority.partial_cmp(&other.priority).unwrap_or(Ordering::Equal).then_with(|| other.order.cmp(&self.order)) }
}

struct ExecutionDone { failed: bool, stop_on_error: bool }

struct ActiveExecution { task: JoinHandle<Result<ExecutionDone>>, interrupt: ExecutionInterrupt }

impl Drop for ActiveExecution { fn drop(&mut self) { self.task.abort(); } }

impl ActiveExecution {
    async fn wait(slot: &mut Option<Self>) -> Result<(Self, ExecutionDone)> {
        let Some(active) = slot.as_mut() else { return future::pending().await };
        let result = (&mut active.task).await;
        Ok((slot.take().expect("active execution present"), result??))
    }
}

async fn wait_task(slot: &mut Option<JoinHandle<Result<()>>>) -> Result<()> {
    let Some(task) = slot.as_mut() else { return future::pending().await };
    let result = task.await;
    *slot = None;
    result?
}

enum ShellControl { Release { msg_id: String, status: String, metadata: Map<String, Value>, complete: oneshot::Sender<bool> }, Interrupt, Stop }

async fn handle_shell(services: &ShellServices<impl LanguageSession>, inbound: &Inbound, execution_count: u64) -> Result<()> {
    let request = &inbound.message;
    let ShellServices { language, shared } = services;
    let msg_type = request.msg_type();
    let is_comm = matches!(msg_type, "comm_open" | "comm_msg" | "comm_close");
    if !is_comm && !msg_type.ends_with("_request") { return Ok(()); }
    let code = || request.content["code"].as_str().unwrap_or("").to_owned();
    let cursor_pos = || request.content["cursor_pos"].as_u64().unwrap_or(0);
    shared.status(request, "busy").await?;
    if is_comm {
        let output = shared.output_context(request, None, false, ExecutionInterrupt::default(), execution_count);
        language.message(
                LanguageMessage { msg_type: msg_type.to_owned(), content: request.content.clone(),
                    buffers: request.buffers.iter().map(|buffer| buffer.to_vec()).collect() }, output.clone()).await?;
        output.flush().await?;
        shared.status(request, "idle").await?;
        return Ok(());
    }
    let content = match msg_type {
        "kernel_info_request" => {
            let info = language.kernel_info().await?;
            let mut features = info.supported_features;
            for (on, f) in [(shared.supports_subshells, "kernel subshells"), (info.debugger, "debugger")] {
                if on && !features.iter().any(|x| x == f) { features.push(f.into()); }
            }
            json!({
                "status": "ok", "protocol_version": "5.3",
                "implementation": info.implementation,
                "implementation_version": info.implementation_version,
                "banner": info.banner, "language_info": info.language_info,
                "help_links": [], "debugger": info.debugger, "supported_features": features,
            })
        }
        "complete_request" => language.complete(CompleteRequest { code: code(), cursor_pos: cursor_pos() }).await?,
        "inspect_request" => {
            language.inspect(InspectRequest { code: code(), cursor_pos: cursor_pos(), detail_level: request.content["detail_level"].as_u64().unwrap_or(0) })
                .await?
        }
        "is_complete_request" => language.is_complete(code()).await?,
        "history_request" => language.history(request.content.clone()).await?,
        "comm_info_request" => language.comm_info(request.content.clone()).await?,
        "connect_request" => shared.connection.as_ref().clone(),
        _ => json!({"status": "ok"}),
    };
    shared.reply(inbound, content).await?;
    shared.status(request, "idle").await
}

async fn run_shell(services: ShellServices<impl LanguageSession>, inbound: Inbound, execution_count: u64) -> Result<()> {
    if let Err(error) = handle_shell(&services, &inbound, execution_count).await {
        services.shared.report_failure(&inbound, execution_count, &error).await?;
        fatal_if_closed(error)?;
    }
    Ok(())
}

async fn run_execution(
    services: ShellServices<impl LanguageSession>, inbound: Inbound, execute: ExecuteRequest, execution_count: u64, interrupt: ExecutionInterrupt
) -> Result<ExecutionDone> {
    let ShellServices { language, shared } = services;
    let request = &inbound.message;
    let stop_on_error = request.content["stop_on_error"].as_bool().unwrap_or(true);
    let silent = execute.silent;
    shared.start_execution(request, &execute, execution_count).await?;
    let output = shared.output_context(request, Some(inbound.reply.identity.clone()), silent, interrupt, execution_count);
    let outcome = language.execute(execute, output.clone()).await;
    let flushed = output.flush().await;
    let outcome = match outcome.and_then(|outcome| flushed.map(|_| outcome)) {
        Ok(outcome) => outcome,
        Err(error) => {
            shared.report_failure(&inbound, execution_count, &error).await?;
            fatal_if_closed(error)?;
            return Ok(ExecutionDone { failed: true, stop_on_error });
        }
    };
    let failed = outcome.error.is_some();
    if let Some(error) = outcome.error { shared.reply_error(&inbound, execution_count, error, Map::new()).await?; } else {
        if !silent && let Some(result) = outcome.result {
            shared.publish(request, "execute_result", json!({"execution_count": execution_count, "data": result, "metadata": outcome.result_metadata})).await?;
        }
        shared.reply(&inbound, json!({
            "status": "ok", "execution_count": execution_count,
            "user_expressions": outcome.user_expressions, "payload": outcome.payload,
        })).await?;
    }
    shared.status(request, "idle").await?;
    Ok(ExecutionDone { failed, stop_on_error })
}

struct Held { item: QueueItem, deadline: Instant }

async fn wait_hold(deadline: Option<Instant>) { if let Some(deadline) = deadline { time::sleep_until(deadline).await } else { future::pending().await } }

fn pop_runnable(queue: &mut BinaryHeap<QueueItem>, execution_active: bool, held: Option<&Held>) -> Option<QueueItem> {
    let mut parked = vec![];
    let runnable = loop {
        let Some(item) = queue.pop() else { break None };
        let execute = item.inbound.message.msg_type() == "execute_request";
        let above_hold = held.is_none_or(|hold| item.priority > hold.item.priority);
        if !execute || (!execution_active && above_hold) { break Some(item); }
        parked.push(item);
    };
    queue.extend(parked);
    runnable
}

struct Shell<L: LanguageSession> {
    services: ShellServices<L>, incoming: mpsc::Receiver<Inbound>, controls: mpsc::Receiver<ShellControl>, queue: BinaryHeap<QueueItem>, order: u64,
    held: Option<Held>, active: Option<ActiveExecution>, pending_shell: Option<JoinHandle<Result<()>>>, stopping: bool,
    /// The count of the last execution that stored history, 0 before the first. As in IPython, every other request reports it.
    execution_count: u64,
}

impl<L: LanguageSession> Drop for Shell<L> { fn drop(&mut self) { if let Some(task) = &self.pending_shell { task.abort(); } } }

impl<L: LanguageSession> Shell<L> {
    fn enqueue(&mut self, inbound: Inbound) {
        let priority = inbound.message.metadata.get("priority").and_then(Value::as_f64).unwrap_or(0.0);
        self.queue.push(QueueItem { priority, order: self.order, inbound });
        self.order += 1;
    }

    /// The execution count to report for `execute`. An execution that stores history advances the count first.
    fn count_execution(&mut self, execute: &ExecuteRequest) -> u64 { if execute.store_history { self.execution_count += 1 } self.execution_count }

    async fn abort_pending(&mut self) -> Result<()> {
        while let Ok(inbound) = self.incoming.try_recv() { self.enqueue(inbound) }
        let shared = &self.services.shared;
        for item in mem::take(&mut self.queue).into_sorted_vec().into_iter().rev() {
            let request = &item.inbound.message;
            if request.msg_type() != "execute_request" { self.queue.push(item); continue; }
            shared.status(request, "busy").await?;
            shared.reply(&item.inbound, json!({"status": "aborted", "execution_count": self.execution_count, "user_expressions": {}, "payload": []})).await?;
            shared.status(request, "idle").await?;
        }
        Ok(())
    }

    /// Answers the held execution, if there is one. True if `release_status` makes it a failure.
    async fn finish_hold(&mut self, release_status: &str, metadata: Map<String, Value>) -> Result<bool> {
        let Some(Held { item, .. }) = self.held.take() else { return Ok(false) };
        let (shared, inbound) = (&self.services.shared, &item.inbound);
        let error = match release_status {
            "error" => Some(("HoldError", "released with status error")), "interrupt" => Some(("KeyboardInterrupt", "")),
            "timeout" => Some(("HoldTimeout", "held execution timed out")), _ => None
        };
        if let Some((ename, evalue)) = error { shared.reply_error(inbound, self.execution_count, LanguageError::new(ename, evalue), metadata).await?; } else {
            shared.send_reply(inbound, json!({"status": "ok", "execution_count": null, "user_expressions": {}, "payload": []}), metadata).await?;
        }
        shared.status(&inbound.message, "idle").await?;
        Ok(error.is_some())
    }

    async fn apply_control(&mut self, control: ShellControl) -> Result<()> {
        match control {
            ShellControl::Release { msg_id, status, metadata, complete } => {
                let found = self.held.as_ref().is_some_and(|held| held.item.inbound.message.msg_id() == msg_id);
                if found && self.finish_hold(&status, metadata).await? { self.abort_pending().await? }
                let _ = complete.send(found);
            }
            ShellControl::Interrupt => {
                if let Some(active) = &self.active { active.interrupt.request()?; }
                self.finish_hold("interrupt", Map::new()).await?;
                self.abort_pending().await?;
            }
            ShellControl::Stop => self.stopping = true,
        }
        Ok(())
    }

    async fn execution_done(&mut self, (active, done): (ActiveExecution, ExecutionDone)) -> Result<()> {
        if done.failed && done.stop_on_error && !active.interrupt.requested() { self.abort_pending().await? }
        Ok(())
    }

    async fn handle_item(&mut self, item: QueueItem) -> Result<()> {
        let inbound = &item.inbound;
        let request = &inbound.message;
        let execute = request.msg_type() == "execute_request";
        let missing = missing_fields(request);
        if !missing.is_empty() {
            let error = LanguageError::new("MissingField", format!("missing required fields: {}", missing.join(", ")));
            self.services.shared.reject(inbound, self.execution_count, error).await?;
            if execute { self.abort_pending().await? }
        } else if !execute {
            // A shell request may need the interpreter thread occupied by the execution we're interrupting.
            self.pending_shell = Some(tokio::spawn(run_shell(self.services.clone(), item.inbound, self.execution_count)));
        } else {
            let execution = execute_request(&request.content);
            if request.metadata.get("hold").and_then(Value::as_bool).unwrap_or(false) {
                self.services.shared.start_execution(request, &execution, self.execution_count).await?;
                self.held = Some(Held { item, deadline: Instant::now() + self.services.shared.config.hold_timeout });
            } else {
                let interrupt = ExecutionInterrupt::default();
                let execution_count = self.count_execution(&execution);
                let task = tokio::spawn(run_execution(self.services.clone(), item.inbound, execution, execution_count, interrupt.clone()));
                self.active = Some(ActiveExecution { task, interrupt });
            }
        }
        Ok(())
    }

    async fn run(mut self) -> Result<()> {
        loop {
            while let Ok(inbound) = self.incoming.try_recv() { self.enqueue(inbound) }
            while let Ok(control) = self.controls.try_recv() { self.apply_control(control).await? }
            if self.active.as_ref().is_some_and(|active| active.task.is_finished()) {
                let done = ActiveExecution::wait(&mut self.active).await?;
                self.execution_done(done).await?;
            }
            if self.pending_shell.as_ref().is_some_and(JoinHandle::is_finished) { wait_task(&mut self.pending_shell).await?; }
            if self.stopping && self.queue.is_empty() && self.active.is_none() && self.pending_shell.is_none() && self.held.is_none() {
                self.services.language.shutdown().await?;
                return Ok(());
            }

            if self.pending_shell.is_none() && let Some(item) = pop_runnable(&mut self.queue, self.active.is_some(), self.held.as_ref()) {
                self.handle_item(item).await?;
                continue;
            }

            tokio::select! {
                message = self.incoming.recv() => self.enqueue(message.ok_or_else(|| Error::closed("shell service"))?),
                control = self.controls.recv() => self.apply_control(control.ok_or_else(|| Error::closed("shell control"))?).await?,
                result = ActiveExecution::wait(&mut self.active) => self.execution_done(result?).await?,
                result = wait_task(&mut self.pending_shell) => result?,
                _ = wait_hold(self.held.as_ref().map(|held| held.deadline)) => {
                    self.finish_hold("timeout", Map::new()).await?;
                    self.abort_pending().await?;
                }
            }
        }
    }
}

type Ready = watch::Receiver<Option<Result<()>>>;
struct ShellHandle { incoming: mpsc::Sender<Inbound>, controls: mpsc::Sender<ShellControl>, task: JoinHandle<Result<()>>, ready: Ready }

impl ShellHandle {
    async fn started(child: Result<(String, Ready)>) -> Result<String> {
        let (id, mut ready) = child?;
        ready.wait_for(Option::is_some).await.map_err(|_| Error::closed("subshell startup"))?.clone().unwrap()?;
        Ok(id)
    }

    // A failed startup can close the receiver before Shells::finished collects the task's result.
    async fn send(&self, control: ShellControl) { let _ = self.controls.send(control).await; }

    async fn start_release(&self, msg_id: &str, status: &str, metadata: &Map<String, Value>) -> Option<oneshot::Receiver<bool>> {
        if !matches!(*self.ready.borrow(), Some(Ok(()))) { return None; }
        let (complete, result) = oneshot::channel();
        self.send(ShellControl::Release { msg_id: msg_id.to_owned(), status: status.to_owned(), metadata: metadata.clone(), complete }).await;
        Some(result)
    }

    async fn stop(self, interrupt: bool) -> Result<()> {
        if interrupt { self.send(ShellControl::Interrupt).await; }
        self.send(ShellControl::Stop).await;
        self.task.await?
    }
}

fn fatal_if_closed(error: Error) -> Result<()> { if error.kind() == ErrorKind::Closed { Err(error) } else { Ok(()) } }

/// A control reply for a request that failed.
fn failure(ename: &str, evalue: impl ToString) -> Value { json!({"status": "error", "ename": ename, "evalue": evalue.to_string(), "traceback": []}) }

/// Handles one serialized `debug_request` off the main kernel loop so control/interrupt stays responsive.
async fn handle_debug(parent: impl LanguageSession, services: KernelServices, inbound: Inbound) -> Result<()> {
    let request = &inbound.message;
    let content = &request.content;
    services.status(request, "busy").await?;
    let (result, error) = match parent.debug(content.clone()).await {
        Ok(result) => (result, None),
        Err(error) => (json!({"response": {
            "type": "response", "request_seq": content["seq"], "command": content["command"],
            "success": false, "message": error.to_string(),
        }}), Some(error)),
    };
    services.reply(&inbound, result.get("response").cloned().unwrap_or_else(|| json!({}))).await?;
    for event in result["events"].as_array().into_iter().flatten() { services.publish(request, "debug_event", event.clone()).await?; }
    services.status(request, "idle").await?;
    error.map_or(Ok(()), fatal_if_closed)
}

async fn handle_set_env(parent: impl LanguageSession, services: KernelServices, inbound: Inbound) -> Result<()> {
    let env = match HashMap::deserialize(&inbound.message.content["env"]) {
        Ok(env) => env,
        Err(error) => return services.reply(&inbound, failure("InvalidInput", format!("'env' must map names to strings or null: {error}"))).await,
    };
    let (reply, error) = match parent.set_env(env).await {
        Ok(()) => (json!({"status": "ok"}), None),
        Err(error) => {
            let ename = if error.kind() == ErrorKind::Unavailable { "SetEnvNotSupported" } else { "SetEnvError" };
            (failure(ename, &error), Some(error))
        }
    };
    services.reply(&inbound, reply).await?;
    error.map_or(Ok(()), fatal_if_closed)
}

/// The parent shell, child subshells by id, and each client session's routed subshell.
struct Shells<L: Language> {
    language: Arc<L>, services: KernelServices, parent: Option<ShellHandle>, children: HashMap<String, ShellHandle>, routes: HashMap<String, String>,
    shell: mpsc::Receiver<Inbound>, debug: UnboundedSender<Inbound>, set_env: UnboundedSender<Inbound>, shutdown: bool
}

impl<L: Language> Shells<L> {
    fn new(language: L, parent: L::Session, services: KernelServices, shell: mpsc::Receiver<Inbound>) -> Self {
        let debug = services.spawn_serial(parent.clone(), handle_debug);
        let set_env = services.spawn_serial(parent.clone(), handle_set_env);
        let parent = Some(services.spawn_shell(future::ready(Ok(parent))));
        Self { language: Arc::new(language), services, parent, children: HashMap::new(), routes: HashMap::new(), shell, debug, set_env, shutdown: false }
    }

    fn all_shells(&self) -> impl Iterator<Item = &ShellHandle> { self.parent.iter().chain(self.children.values()) }

    /// Reserve the id and queue now. Only explicit creation waits for the language's factory.
    fn create(&mut self, requested_id: Option<String>) -> Result<(String, Ready)> {
        if !self.services.supports_subshells { return Err(Error::new(ErrorKind::Unavailable, "kernel subshells are not supported")); }
        let id = requested_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        if id.is_empty() { return Err(Error::new(ErrorKind::InvalidInput, "subshell_id cannot be empty")); }
        let child = self.children.entry(id.clone()).or_insert_with(|| {
            let language = self.language.clone();
            self.services.spawn_shell(async move { language.create_child().await })
        });
        Ok((id, child.ready.clone()))
    }

    fn remove(&mut self, id: &str) -> Option<ShellHandle> { self.routes.retain(|_, routed| routed != id); self.children.remove(id) }

    async fn route(&mut self, inbound: Inbound) -> Result<()> {
        let request = &inbound.message;
        if request.msg_type() == "shutdown_request" {
            self.services.status(request, "busy").await?;
            self.services.reply(&inbound, shutdown_reply(&request.content)).await?;
            self.services.status(request, "idle").await?;
            self.shutdown = true;
            return Ok(());
        }
        let target = match request.subshell_id() {
            Some(sub) => match self.create(Some(sub.to_owned())) {
                Ok((id, _)) => Some(id), Err(error) => return self.services.reject(&inbound, 0, LanguageError::new("SubshellCreationError", error)).await
            },
            None if request.msg_type() == "execute_request" => request.session().and_then(|c| self.routes.get(c)).cloned(),
            None => None,
        };
        let shell = match &target { Some(id) => self.children.get(id), None => self.parent.as_ref() };
        let rejected = match shell { Some(shell) => shell.incoming.send(inbound).await.err().map(|error| error.0), None => Some(inbound) };
        if let Some(inbound) = rejected {
            let id = target.as_deref().unwrap_or("");
            self.services.reject(&inbound, 0, LanguageError::new("SubshellNotFound", format!("Unknown subshell_id {id:?}"))).await?;
        }
        Ok(())
    }

    /// Routes shell requests that arrived before a control request, so that the control request applies to them too.
    async fn route_pending(&mut self) -> Result<()> { while !self.shutdown && let Ok(inbound) = self.shell.try_recv() { self.route(inbound).await?; } Ok(()) }

    async fn interrupt(&mut self) -> Result<()> {
        self.route_pending().await?;
        for shell in self.all_shells() { shell.send(ShellControl::Interrupt).await; }
        Ok(())
    }

    /// Opens or closes a client session's route for `kernmini.subshell()`.
    fn apply_command(&mut self, command: SessionCommand) {
        match command {
            SessionCommand::Open { client_session, subshell_id, complete } => {
                let result = if self.routes.contains_key(&client_session) {
                    Err(Error::new(ErrorKind::InvalidInput, "this client session already has a subshell route"))
                } else { self.create(subshell_id) };
                if let Ok((id, _)) = &result { self.routes.insert(client_session, id.clone()); }
                tokio::spawn(async move { let _ = complete.send(ShellHandle::started(result).await); });
            }
            SessionCommand::Close { client_session, subshell_id, delete, complete } => {
                if self.routes.get(&client_session) != Some(&subshell_id) {
                    let _ = complete.send(Err(Error::new(ErrorKind::InvalidInput, "subshell route is not active")));
                    return;
                }
                self.routes.remove(&client_session);
                match delete.then(|| self.remove(&subshell_id)).flatten() {
                    Some(shell) => self.services.background(async move {
                        shell.stop(false).await?;
                        let _ = complete.send(Ok(()));
                        Ok(())
                    }),
                    None => { let _ = complete.send(Ok(())); }
                }
            }
        }
    }

    async fn control(&mut self, inbound: Inbound) -> Result<()> {
        let request = &inbound.message;
        let content = &request.content;
        let ok = json!({"status": "ok"});
        let reply = match request.msg_type() {
            "shutdown_request" => { self.shutdown = true; shutdown_reply(content) }
            "interrupt_request" => { self.interrupt().await?; ok }
            "create_subshell_request" => {
                let child = self.create(content["subshell_id"].as_str().map(str::to_owned));
                self.services.reply_after(inbound, async move {
                    Ok(match ShellHandle::started(child).await {
                        Ok(id) => json!({"status": "ok", "subshell_id": id}),
                        Err(error) => failure(if error.kind() == ErrorKind::Unavailable { "SubshellsNotSupported" } else { "SubshellCreationError" }, error),
                    })
                });
                return Ok(());
            }
            "list_subshell_request" => json!({"status": "ok", "subshell_id": self.children.keys().collect::<Vec<_>>()}),
            "delete_subshell_request" => {
                let id = content["subshell_id"].as_str().unwrap_or("");
                match self.remove(id) {
                    None => failure("SubshellNotFound", format!("Unknown subshell_id {id:?}")),
                    Some(shell) => { self.services.reply_after(inbound, async move { shell.stop(true).await?; Ok(ok) }); return Ok(()); }
                }
            }
            "release_request" => {
                self.route_pending().await?;
                let (msg_id, status) = (content["msg_id"].as_str().unwrap_or(""), content["status"].as_str().unwrap_or("ok"));
                let metadata = content["metadata"].as_object().cloned().unwrap_or_default();
                let mut waiters = vec![];
                for shell in self.all_shells() { if let Some(waiter) = shell.start_release(msg_id, status, &metadata).await { waiters.push(waiter); } }
                let wait = async move {
                    let mut found = false;
                    for waiter in waiters { found |= waiter.await.unwrap_or(false); }
                    Ok(json!({"status": "ok", "found": found}))
                };
                if self.shutdown { wait.await? } else { self.services.reply_after(inbound, wait); return Ok(()); }
            }
            "set_env_request" => { self.set_env.send(inbound)?; return Ok(()); }
            "debug_request" => { self.debug.send(inbound)?; return Ok(()); }
            msg_type if msg_type.ends_with("_request") => ok,
            _ => return Ok(()),
        };
        self.services.reply(&inbound, reply).await
    }

    /// Signal all shells before waiting: one blocked session can prevent a sibling's teardown on the same loop.
    async fn shutdown(self, mut result: Result<()>) -> Result<()> {
        let mut stopping = JoinSet::new();
        for shell in self.parent.into_iter().chain(self.children.into_values()) { stopping.spawn(shell.stop(true)); }
        while let Some(stopped) = stopping.join_next().await {
            if let Err(error) = stopped? { if result.is_ok() { result = Err(error); } else { eprintln!("kernel shutdown failed: {error}"); } }
        }
        result
    }
}

async fn next_finished(parent: &mut Option<ShellHandle>, children: &mut HashMap<String, ShellHandle>) -> (Option<String>, Result<()>) {
    let (id, result) = poll_fn(|cx| {
        if let Some(parent) = parent && let Poll::Ready(result) = Pin::new(&mut parent.task).poll(cx) { return Poll::Ready((None, result)); }
        for (id, shell) in children.iter_mut() {
            if let Poll::Ready(result) = Pin::new(&mut shell.task).poll(cx) { return Poll::Ready((Some(id.clone()), result)); }
        }
        Poll::Pending
    }).await;
    (id, result.map_err(Error::from).and_then(|r| r))
}

pub async fn run_kernel(connection_file: impl AsRef<Path>, language: impl Language) -> Result<()> {
    let interrupt = KernelInterrupter::default();
    let signals = async { while tokio::signal::ctrl_c().await.is_ok() { interrupt.interrupt(); } future::pending::<()>().await };
    tokio::select! {
        result = run_kernel_with_interrupter(connection_file, language, interrupt.clone()) => result,
        () = signals => unreachable!(),
    }
}

/// Runs `run_kernel` on a new multi-threaded Tokio runtime, for a program that has none. The runtime awaits `language` first, so starting the language can use it, as `ThreadWorker::start` does.
pub fn run_kernel_blocking<L: Language>(connection_file: impl AsRef<Path>, language: impl Future<Output = Result<L>>) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(async { run_kernel(connection_file, language.await?).await })
}

pub async fn run_kernel_with_interrupter(connection_file: impl AsRef<Path>, language: impl Language, interrupt: KernelInterrupter) -> Result<()> {
    let config = KernelConfig::from_env();
    let connection = ConnectionInfo::read(connection_file)?;
    let session = Session::new(connection.key.as_bytes().to_vec(), "kernel");
    let Transport { shell, mut control, iopub, stdin, mut servers } = Transport::bind(&connection, &session, config.iopub_capacity).await?;
    let (subshells, mut subshell_commands) = mpsc::unbounded_channel();
    let (failures, mut failed) = mpsc::unbounded_channel();
    let services = KernelServices { iopub, stdin, session, connection: Arc::new(connection.connect_reply()), supports_subshells: language.supports_children(),
        config, subshells, failures };
    let terminate = termination_signal();
    tokio::pin!(terminate);
    let parent = language.parent();
    parent.set_kernel_context(services.output_context(&Message::default(), None, false, ExecutionInterrupt::default(), 0)).await?;
    let mut shells = Shells::new(language, parent, services, shell);
    let result = async {
        while !shells.shutdown {
            tokio::select! {
                result = servers.join_next() => {
                    result.expect("kernel services are running")??;
                    return Err(Error::closed("kernel service"));
                }
                error = failed.recv() => return Err(error.unwrap_or_else(|| Error::closed("kernel output"))),
                (id, ended) = next_finished(&mut shells.parent, &mut shells.children) => {
                    match &id { Some(id) => { shells.remove(id); } None => shells.parent = None }
                    ended?;
                    if id.is_none() { return Ok(()); }
                }
                _ = &mut terminate => return Ok(()),
                _ = interrupt.notified() => shells.interrupt().await?,
                message = shells.shell.recv() => shells.route(message.ok_or_else(|| Error::closed("shell service"))?).await?,
                command = subshell_commands.recv() => shells.apply_command(command.ok_or_else(|| Error::closed("subshell command service"))?),
                message = control.recv() => shells.control(message.ok_or_else(|| Error::closed("control service"))?).await?,
            }
        }
        Ok(())
    }.await;
    let result = shells.shutdown(result).await;
    drop(failed);
    servers.shutdown().await;
    result
}
