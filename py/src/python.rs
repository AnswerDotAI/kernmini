use async_trait::async_trait;
use kernmini::{
    CompleteRequest, DebugEventSender, Error, ErrorKind, ExecuteOutcome, ExecuteRequest, ExecutionContext, InspectRequest, KernelInfo, KernelInterrupter,
    Language, LanguageError, LanguageEvent, LanguageMessage, LanguageSession, Result, reply_defaults,
};
use pyo3::exceptions::asyncio::CancelledError;
use pyo3::exceptions::{PyKeyboardInterrupt, PyOSError, PyRuntimeError, PyTimeoutError, PyValueError};
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBytes, PyDict, PyList, PyString, PyTuple};
use pyo3_async_runtimes::TaskLocals;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::mem;
use std::path::PathBuf;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, Weak};
use std::thread;
use std::thread::JoinHandle;
use tokio::{task, time};

pyo3::create_exception!(_native, KernelError, PyRuntimeError, "Raised when kernel transport, protocol, or worker execution fails.");

pub(crate) fn py_error(error: Error) -> PyErr {
    use std::error::Error as _;
    let mut source = error.source();
    let mut errno = None;
    while let Some(cause) = source {
        if let Some(io) = cause.downcast_ref::<std::io::Error>() { errno = io.raw_os_error(); }
        source = cause.source();
    }
    let exception = match error.kind() {
        ErrorKind::Interrupted => PyKeyboardInterrupt::new_err(error.to_string()), ErrorKind::TimedOut => PyTimeoutError::new_err(error.to_string()),
        ErrorKind::InvalidInput => PyValueError::new_err(error.to_string()),
        ErrorKind::Io => match errno { Some(errno) => PyOSError::new_err((errno, error.to_string())), None => PyOSError::new_err(error.to_string()) },
        _ => KernelError::new_err(error.to_string())
    };
    Python::attach(|py| {
        let _ = exception.value(py).setattr("kind", format!("{:?}", error.kind()));
        let mut source = error.source();
        while let Some(cause) = source {
            if let Some(cause) = cause.downcast_ref::<PyErr>() { exception.set_cause(py, Some(cause.clone_ref(py))); break; }
            source = cause.source();
        }
    });
    exception
}

/// `value` as JSON. Lone surrogates in its strings become U+FFFD.
pub(crate) fn py_to_json(py: Python<'_>, value: &Bound<'_, PyAny>) -> PyResult<Value> {
    let kwargs = PyDict::new(py);
    kwargs.set_item("default", py.import("fastcore.nbio")?.getattr("jupyter_json_default")?)?;
    kwargs.set_item("ensure_ascii", false)?;
    let text = py.import("json")?.call_method("dumps", (value,), Some(&kwargs))?.cast_into::<PyString>()?.to_string_lossy().into_owned();
    serde_json::from_str(&text).map_err(|error| py_error(Error::from(error)))
}

pub(crate) fn json_to_py(py: Python<'_>, value: &Value) -> PyResult<Py<PyAny>> { Ok(py.import("json")?.call_method1("loads", (value.to_string(),))?.unbind()) }

fn py_buffers(value: &Bound<'_, PyAny>) -> PyResult<Vec<Vec<u8>>> {
    if value.is_none() { return Ok(vec![]); }
    value.try_iter()?.map(|item| Ok(item?.cast::<PyBytes>()?.as_bytes().to_vec())).collect()
}

/// Runs `f` with the GIL on one of Tokio's blocking threads. A cell that holds the GIL then blocks only that thread, never the worker threads that serve heartbeats and control requests.
async fn attach<T: Send + 'static>(f: impl FnOnce(Python<'_>) -> PyResult<T> + Send + 'static) -> Result<T> {
    task::spawn_blocking(move || Python::attach(f)).await?.map_err(Error::adapter)
}

/// Runs `f` with the GIL from a synchronous method. Tokio first moves this worker thread's other tasks to another thread.
fn attach_blocking<T>(f: impl FnOnce(Python<'_>) -> PyResult<T>) -> Result<T> { task::block_in_place(|| Python::attach(f)).map_err(Error::adapter) }

fn thread_ident(py: Python<'_>) -> PyResult<libc::c_ulong> { py.import("threading")?.call_method0("get_ident")?.extract() }

/// The thread that runs the kernel and the parent session's event loop.
static MAIN_THREAD: OnceLock<libc::c_ulong> = OnceLock::new();

/// Whether kernmini interrupts user code on `thread` with SIGINT. Python runs signal handlers only on the main thread. SIGINT also ends a blocking system call there, such as `time.sleep`.
fn signals(thread: libc::c_ulong) -> bool { cfg!(unix) && MAIN_THREAD.get() == Some(&thread) }

/// A session's state for `kernmini.user_code()`, shared by its executions and, in the parent session, by the SIGINT handler.
#[derive(Default)]
struct UserCode {
    /// The thread running code inside `user_code()`, and how deeply `user_code()` blocks nest there.
    thread: Option<libc::c_ulong>, depth: u32,
    /// An interrupt of the current execution that nothing has delivered yet.
    pending: bool,
    /// kernmini has sent SIGINT to the main thread, and the SIGINT handler hasn't run yet.
    woken: bool,
}

type SharedUserCode = Arc<Mutex<UserCode>>;

fn lock(code: &Mutex<UserCode>) -> MutexGuard<'_, UserCode> { code.lock().expect("user code lock poisoned") }

/// Delivers one execution's interrupts.
struct Delivery { hook: bool, task: Py<PyAny>, interrupts: Interrupts }

impl Delivery {
    /// Handles one interrupt request on the engine's thread. The engine must never wait for the GIL. A separate thread does the work that needs it.
    fn request(self: &Arc<Self>) -> Result<()> {
        self.interrupts.interrupted.store(true, AtomicOrdering::Release);
        if !self.hook {
            let main = {
                let mut code = lock(&self.interrupts.code);
                code.pending = true;
                let main = code.thread.filter(|&thread| signals(thread));
                code.woken |= main.is_some();
                main
            };
            #[cfg(unix)]
            if let Some(thread) = main {
                let error = unsafe { libc::pthread_kill(thread as libc::pthread_t, libc::SIGINT) };
                if error != 0 { return Err(Error::adapter(std::io::Error::from_raw_os_error(error))); }
            }
        }
        let delivery = self.clone();
        thread::spawn(move || {
            Python::attach(|py| {
                if let Err(error) = delivery.deliver(py) { eprintln!("kernmini: interrupt delivery failed: {error}") }
            })
        });
        Ok(())
    }

    /// Calls the shell's `interrupt()` hook if it has one. Otherwise it injects `KeyboardInterrupt` into user code on a subshell's thread. It also asks the event loop to cancel the task for an interrupt that user code never receives.
    fn deliver(&self, py: Python<'_>) -> PyResult<()> {
        if self.hook { self.interrupts.target.call_method0(py, "interrupt")?; return Ok(()); }
        let thread = {
            let mut code = lock(&self.interrupts.code);
            match code.thread { Some(thread) if code.pending && !signals(thread) => { code.pending = false; Some(thread) } _ => None }
        };
        if let Some(thread) = thread {
            // CPython takes an unsigned long; PyO3 declares the argument as signed.
            let changed = unsafe { ffi::PyThreadState_SetAsyncExc(thread as libc::c_long, ffi::PyExc_KeyboardInterrupt) };
            if changed > 1 {
                unsafe { ffi::PyThreadState_SetAsyncExc(thread as libc::c_long, ptr::null_mut()); }
                return Err(PyRuntimeError::new_err("interrupt matched multiple Python threads"));
            }
        }
        let cancel = Py::new(py, DeferredCancel { task: self.task.clone_ref(py), code: self.interrupts.code.clone() })?;
        self.interrupts.locals.event_loop(py).call_method1("call_soon_threadsafe", (cancel,))?;
        Ok(())
    }
}

/// Cancels an execution's task for an interrupt that user code never received. The event loop calls it when the loop next runs. The task is then waiting at an `await`, or finished.
#[pyclass]
struct DeferredCancel { task: Py<PyAny>, code: SharedUserCode }

#[pymethods]
impl DeferredCancel {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        if self.task.bind(py).call_method0("done")?.is_truthy()? { return Ok(()); }
        let cancel = { let mut code = lock(&self.code); code.thread.is_none() && mem::take(&mut code.pending) };
        if cancel { self.task.call_method0(py, "cancel")?; }
        Ok(())
    }
}

/// What an execution's sink needs to deliver its interrupts.
#[derive(Clone)]
struct Interrupts { target: Arc<Py<PyAny>>, locals: TaskLocals, code: SharedUserCode, interrupted: Arc<AtomicBool> }

#[pyclass]
struct ExecutionSink { context: ExecutionContext, interrupts: Option<Interrupts> }

#[pymethods]
impl ExecutionSink {
    fn started(&self, py: Python<'_>, task: Py<PyAny>) -> PyResult<()> {
        let Some(interrupts) = &self.interrupts else { return Ok(()) };
        lock(&interrupts.code).pending = false;
        let delivery = Arc::new(Delivery { hook: interrupts.target.bind(py).hasattr("interrupt")?, task, interrupts: interrupts.clone() });
        self.context.set_interrupt_handler(Arc::new(move || delivery.request())).map_err(py_error)
    }

    /// `kernmini.user_code()` returns the current execution's sink. An interrupt that arrived before the block raises `KeyboardInterrupt` as it starts.
    fn __enter__(&self, py: Python<'_>) -> PyResult<()> {
        let Some(interrupts) = &self.interrupts else { return Ok(()) };
        let thread = thread_ident(py)?;
        let mut code = lock(&interrupts.code);
        if mem::take(&mut code.pending) { return Err(PyKeyboardInterrupt::new_err("")); }
        if code.depth == 0 { code.thread = Some(thread) }
        code.depth += 1;
        Ok(())
    }

    #[pyo3(signature = (*_exc_info))]
    fn __exit__(&self, _exc_info: &Bound<'_, PyTuple>) {
        let Some(interrupts) = &self.interrupts else { return };
        let thread = {
            let mut code = lock(&interrupts.code);
            code.depth -= 1;
            if code.depth > 0 { return; }
            code.thread.take()
        };
        // A `KeyboardInterrupt` injected as the block ended may not have fired yet. It would fire outside user code.
        if let Some(thread) = thread { unsafe { ffi::PyThreadState_SetAsyncExc(thread as libc::c_long, ptr::null_mut()); } }
    }

    #[pyo3(signature = (subshell_id=None))]
    fn open_subshell(&self, py: Python<'_>, subshell_id: Option<String>) -> PyResult<String> {
        let context = self.context.clone();
        py.detach(|| context.open_subshell(subshell_id)).map_err(py_error)
    }

    #[pyo3(signature = (subshell_id, delete=true))]
    fn close_subshell(&self, py: Python<'_>, subshell_id: String, delete: bool) -> PyResult<()> {
        let context = self.context.clone();
        py.detach(|| context.close_subshell(subshell_id, delete)).map_err(py_error)
    }

    fn parent(&self, py: Python<'_>) -> PyResult<Py<PyAny>> { json_to_py(py, &self.context.parent()) }

    fn metadata(&self, py: Python<'_>) -> PyResult<Py<PyAny>> { json_to_py(py, self.context.metadata()) }

    fn publish(
        &self, py: Python<'_>, msg_type: String, content: &Bound<'_, PyAny>, metadata: &Bound<'_, PyAny>, identity: &Bound<'_, PyAny>,
        buffers: &Bound<'_, PyAny>) -> PyResult<()> {
        let identity = if identity.is_none() { None } else { Some(identity.cast::<PyBytes>()?.as_bytes().to_vec()) };
        let event = LanguageEvent::Message { msg_type, content: py_to_json(py, content)?, metadata: py_to_json(py, metadata)?, identity,
            buffers: py_buffers(buffers)? };
        py.detach(|| self.context.emit_blocking(event)).map_err(py_error)
    }

    fn stream(&self, py: Python<'_>, name: String, text: &Bound<'_, PyString>) -> PyResult<()> {
        let text = text.to_string_lossy().into_owned();
        py.detach(|| self.context.emit_blocking(LanguageEvent::Stream { name, text })).map_err(py_error)
    }

    fn input(&self, py: Python<'_>, prompt: String, password: bool) -> PyResult<String> {
        let context = self.context.clone();
        py.detach(|| context.input(prompt, password)).map_err(py_error)
    }
}

#[pyclass]
struct SignalRouter { interrupt: KernelInterrupter, code: SharedUserCode }

#[pymethods]
impl SignalRouter {
    /// The SIGINT that kernmini sends raises `KeyboardInterrupt` in user code on the main thread. Any other SIGINT, such as Ctrl-C in a terminal, interrupts the whole kernel.
    fn __call__(&self, _signum: i32, _frame: Py<PyAny>) -> PyResult<()> {
        let raise = {
            let mut code = lock(&self.code);
            mem::take(&mut code.woken).then(|| code.thread.is_some() && mem::take(&mut code.pending))
        };
        match raise { None => self.interrupt.interrupt(), Some(true) => return Err(PyKeyboardInterrupt::new_err("")), Some(false) => {} }
        Ok(())
    }
}

#[pyclass]
struct DebugRouter { sender: DebugEventSender }

#[pymethods]
impl DebugRouter {
    fn __call__(&self, py: Python<'_>, event: &Bound<'_, PyAny>) -> PyResult<()> { (self.sender)(py_to_json(py, event)?); Ok(()) }
}

struct ChildLoop { event_loop: Mutex<Option<Py<PyAny>>>, thread: Mutex<Option<JoinHandle<()>>> }

impl ChildLoop {
    fn new() -> Self { Self { event_loop: Mutex::new(None), thread: Mutex::new(None) } }

    fn stop(&self) {
        let Some(event_loop) = self.event_loop.lock().expect("child loop lock poisoned").take() else { return };
        Python::attach(|py| {
            if let Ok(stop) = event_loop.getattr(py, "stop") { let _ = event_loop.call_method1(py, "call_soon_threadsafe", (stop,)); }
        });
    }

    async fn shutdown(&self) -> Result<()> {
        self.stop();
        let thread = self.thread.lock().expect("child thread lock poisoned").take();
        if let Some(thread) = thread {
            let joined = task::spawn_blocking(move || thread.join().is_ok()).await?;
            if !joined { return Err(Error::closed("child Python session during shutdown")); }
        }
        Ok(())
    }
}

impl Drop for ChildLoop {
    fn drop(&mut self) {
        self.stop();
        if let Some(thread) = self.thread.lock().expect("child thread lock poisoned").take() && thread.thread().id() != thread::current().id() {
            thread::spawn(move || { let _ = thread.join(); });
        }
    }
}

#[derive(Clone)]
struct PyLanguageSession { target: Arc<Py<PyAny>>, locals: TaskLocals, code: SharedUserCode, _child_loop: Option<Arc<ChildLoop>> }

impl PyLanguageSession {
    fn new(py: Python<'_>, target: Py<PyAny>) -> PyResult<Self> {
        let locals = pyo3_async_runtimes::tokio::get_current_locals(py)?;
        Self::with_locals(py, target, locals, None)
    }

    fn with_locals(py: Python<'_>, target: Py<PyAny>, locals: TaskLocals, child_loop: Option<Arc<ChildLoop>>) -> PyResult<Self> {
        py.import("kernmini._bridge")?.call_method1("bind_shell", (target.bind(py),))?;
        Ok(Self { target: Arc::new(target), locals, code: SharedUserCode::default(), _child_loop: child_loop })
    }

    async fn request(&self, method: &'static str, content: Value) -> Result<Option<Value>> {
        let (target, locals) = (self.target.clone(), self.locals.clone());
        let future = attach(move |py| {
            let awaitable = py.import("kernmini._bridge")?.call_method1("request", (target.bind(py), method, json_to_py(py, &content)?))?;
            pyo3_async_runtimes::into_future_with_locals(&locals, awaitable)
        }).await?;
        let result = future.await.map_err(Error::adapter)?;
        attach(move |py| if result.is_none(py) { Ok(None) } else { py_to_json(py, result.bind(py)).map(Some) }).await
    }
}

type SessionReady = Arc<Mutex<Option<tokio::sync::oneshot::Sender<Result<PyLanguageSession>>>>>;

#[pyclass]
struct ChildReady { created: SessionReady, child_loop: Weak<ChildLoop> }

#[pymethods]
impl ChildReady {
    fn __call__(&self, py: Python<'_>, event_loop: Py<PyAny>, target: Py<PyAny>) -> PyResult<()> {
        let child_loop = self.child_loop.upgrade().ok_or_else(|| py_error(Error::closed("child Python session during startup")))?;
        *child_loop.event_loop.lock().expect("child loop lock poisoned") = Some(event_loop.clone_ref(py));
        let locals = TaskLocals::new(event_loop.bind(py).clone()).copy_context(py)?;
        let session = PyLanguageSession::with_locals(py, target, locals, Some(child_loop))?;
        if self.created.lock().expect("child startup lock poisoned").take().unwrap().send(Ok(session)).is_err() { event_loop.call_method0(py, "stop")?; }
        Ok(())
    }
}

struct PyLanguage { factory: Arc<Py<PyAny>>, loop_factory: Arc<Py<PyAny>>, parent: PyLanguageSession }

#[async_trait]
impl Language for PyLanguage {
    type Session = PyLanguageSession;

    fn parent(&self) -> Self::Session { self.parent.clone() }

    fn supports_children(&self) -> bool { true }

    async fn create_child(&self) -> Result<Self::Session> {
        let (factory, loop_factory) = (self.factory.clone(), self.loop_factory.clone());
        let child_loop = Arc::new(ChildLoop::new());
        let thread_loop = Arc::downgrade(&child_loop);
        let (created, result) = tokio::sync::oneshot::channel();
        let created = Arc::new(Mutex::new(Some(created)));
        let thread = thread::spawn(move || {
            let outcome = Python::attach(|py| -> PyResult<()> {
                let ready = Py::new(py, ChildReady { created: created.clone(), child_loop: thread_loop })?;
                py.import("kernmini._bridge")?.call_method1("run_child_loop", (factory.bind(py), loop_factory.bind(py), ready))?;
                Ok(())
            });
            if let Err(error) = outcome && let Some(created) = created.lock().expect("child startup lock poisoned").take() {
                let _ = created.send(Err(Error::adapter(error)));
            }
        });
        *child_loop.thread.lock().expect("child thread lock poisoned") = Some(thread);
        result.await.map_err(|error| Error::closed("child Python session during startup").caused_by(error))?
    }
}

#[async_trait]
impl LanguageSession for PyLanguageSession {
    fn kernel_info(&self) -> Result<KernelInfo> {
        attach_blocking(|py| {
            let value = py_to_json(py, self.target.call_method0(py, "kernel_info")?.bind(py))?;
            Ok(KernelInfo { implementation: value["implementation"].as_str().unwrap_or("python").to_owned(),
                implementation_version: value["implementation_version"].as_str().unwrap_or("0").to_owned(),
                banner: value["banner"].as_str().unwrap_or("").to_owned(), language_info: value.get("language_info").cloned().unwrap_or_else(|| json!({})) })
        })
    }

    fn supported_features(&self) -> Vec<String> {
        attach_blocking(|py| py_to_json(py, self.target.call_method0(py, "kernel_info")?.bind(py))).ok()
            .and_then(|value| serde_json::from_value(value["supported_features"].clone()).ok()).unwrap_or_default()
    }

    fn supports_debugger(&self) -> bool { attach_blocking(|py| self.target.bind(py).hasattr("debug_request")).unwrap_or(false) }

    fn set_debug_sender(&self, sender: DebugEventSender) -> Result<()> {
        attach_blocking(|py| {
            if self.target.bind(py).hasattr("debugger")? {
                self.target.getattr(py, "debugger")?.setattr(py, "event_callback", Py::new(py, DebugRouter { sender })?)?;
            }
            Ok(())
        })
    }

    fn set_kernel_context(&self, context: ExecutionContext) -> Result<()> {
        attach_blocking(|py| {
            let sink = Py::new(py, ExecutionSink { context, interrupts: None })?;
            py.import("kernmini._bridge")?.call_method1("set_kernel_sink", (sink,))?;
            Ok(())
        })
    }

    async fn execute(&self, request: ExecuteRequest, context: ExecutionContext) -> Result<ExecuteOutcome> {
        let interrupted = Arc::new(AtomicBool::new(false));
        let interrupts = Interrupts { target: self.target.clone(), locals: self.locals.clone(), code: self.code.clone(), interrupted: interrupted.clone() };
        let (target, locals, sink_context) = (self.target.clone(), self.locals.clone(), context.clone());
        let future = attach(move |py| {
            let kwargs = PyDict::new(py);
            kwargs.set_item("silent", request.silent)?;
            kwargs.set_item("store_history", request.store_history)?;
            kwargs.set_item("user_expressions", json_to_py(py, &request.user_expressions)?)?;
            kwargs.set_item("allow_stdin", request.allow_stdin)?;
            kwargs.set_item("execution_count", sink_context.execution_count())?;
            let sink = Py::new(py, ExecutionSink { context: sink_context, interrupts: Some(interrupts) })?;
            let bridge = py.import("kernmini._bridge")?;
            let awaitable = bridge.call_method("execute", (target.bind(py), sink, request.code), Some(&kwargs))?;
            pyo3_async_runtimes::into_future_with_locals(&locals, awaitable)
        }).await?;

        let result = future.await;
        let interrupted = interrupted.load(AtomicOrdering::Acquire);
        // An interrupt cancels a task that waits at an `await`. The shell needn't catch the `CancelledError`, or a `KeyboardInterrupt`.
        let value = attach(move |py| match result {
            Err(error) if interrupted && (error.is_instance_of::<CancelledError>(py) || error.is_instance_of::<PyKeyboardInterrupt>(py)) => Ok(None),
            result => py_to_json(py, result?.bind(py)).map(Some),
        }).await?.ok_or_else(|| Error::new(ErrorKind::Interrupted, "execution interrupted"))?;

        if let Some(streams) = value.get("streams").and_then(Value::as_array) {
            for stream in streams {
                context.emit(LanguageEvent::Stream { name: stream["name"].as_str().unwrap_or("stdout").into(),
                        text: stream["text"].as_str().unwrap_or("").into() }).await?;
            }
        }
        let mut error = value.get("error").filter(|error| !error.is_null()).map(|error| LanguageError {
            ename: error["ename"].as_str().unwrap_or("Error").to_owned(), evalue: error["evalue"].as_str().unwrap_or("").to_owned(),
            traceback: error["traceback"].as_array().map(|lines| lines.iter().filter_map(Value::as_str).map(str::to_owned).collect()).unwrap_or_default() });
        if interrupted && error.as_ref().is_some_and(|error| error.ename == "CancelledError") {
            error = Some(LanguageError { ename: "KeyboardInterrupt".into(), evalue: "".into(), traceback: vec![] });
        }
        Ok(ExecuteOutcome { result: value.get("result").filter(|result| !result.is_null()).cloned(),
            result_metadata: value.get("result_metadata").cloned().unwrap_or_else(|| json!({})), error,
            user_expressions: value.get("user_expressions").cloned().unwrap_or_else(|| json!({})),
            payload: value.get("payload").cloned().unwrap_or_else(|| json!([])) })
    }

    async fn complete(&self, request: CompleteRequest) -> Result<Value> {
        Ok(self.request("complete", json!({"code": request.code, "cursor_pos": request.cursor_pos})).await?
            .unwrap_or_else(|| reply_defaults::complete(request.cursor_pos)))
    }

    async fn inspect(&self, request: InspectRequest) -> Result<Value> {
        Ok(self.request("inspect", json!({"code": request.code, "cursor_pos": request.cursor_pos, "detail_level": request.detail_level})).await?
            .unwrap_or_else(reply_defaults::inspect))
    }

    async fn is_complete(&self, code: String) -> Result<Value> {
        Ok(self.request("is_complete", json!({"code": code})).await?.unwrap_or_else(reply_defaults::is_complete))
    }

    async fn history(&self, request: Value) -> Result<Value> { Ok(self.request("history", request).await?.unwrap_or_else(reply_defaults::history)) }

    async fn comm_info(&self, request: Value) -> Result<Value> { Ok(self.request("comm_info", request).await?.unwrap_or_else(reply_defaults::comm_info)) }

    async fn debug(&self, request: Value) -> Result<Value> {
        if !self.supports_debugger() { return Ok(reply_defaults::debug()); }
        let target = self.target.clone();
        attach(move |py| {
            let request = json_to_py(py, &request)?;
            py_to_json(py, target.call_method1(py, "debug_request", (request,))?.bind(py))
        }).await
    }

    async fn message(&self, message: LanguageMessage, context: ExecutionContext) -> Result<()> {
        let (target, locals) = (self.target.clone(), self.locals.clone());
        let future = attach(move |py| {
            let sink = Py::new(py, ExecutionSink { context, interrupts: None })?;
            let buffers = PyList::new(py, message.buffers.iter().map(|buffer| PyBytes::new(py, buffer)))?;
            let bridge = py.import("kernmini._bridge")?;
            let awaitable = bridge.call_method1("message", (target.bind(py), sink, message.msg_type, json_to_py(py, &message.content)?, buffers))?;
            pyo3_async_runtimes::into_future_with_locals(&locals, awaitable)
        }).await?;
        future.await.map_err(Error::adapter)?;
        Ok(())
    }

    async fn set_env(&self, env: HashMap<String, Option<String>>) -> Result<()> {
        let (target, locals) = (self.target.clone(), self.locals.clone());
        let future = attach(move |py| {
            if !target.bind(py).hasattr("set_env")? { return Ok(None); }
            let py_env = PyDict::new(py);
            for (k, v) in env { py_env.set_item(k, v)?; }
            let awaitable = py.import("kernmini._bridge")?.call_method1("set_env", (target.bind(py), py_env))?;
            pyo3_async_runtimes::into_future_with_locals(&locals, awaitable).map(Some)
        }).await?;
        let Some(future) = future else { return Err(Error::new(ErrorKind::Unavailable, "set_env is not supported")); };
        future.await.map_err(Error::adapter)?;
        Ok(())
    }

    async fn shutdown(&self) -> Result<()> {
        let (target, locals) = (self.target.clone(), self.locals.clone());
        let future = attach(move |py| {
            let awaitable = py.import("kernmini._bridge")?.call_method1("shutdown", (target.bind(py),))?;
            pyo3_async_runtimes::into_future_with_locals(&locals, awaitable)
        }).await?;
        let result = future.await.map_err(Error::adapter);
        if let Some(child_loop) = &self._child_loop { child_loop.shutdown().await? }
        result.map(|_| ())
    }
}

// Parent death can bypass Python shutdown. Include active foreground jobs
// in the kernel's last process-group cleanup without needing the GIL.
static COMMAND_GROUPS: Mutex<Vec<i32>> = Mutex::new(Vec::new());

/// Include a command's private POSIX process group in standalone kernel teardown.
#[pyclass]
struct CommandGroup { pid: i32 }

#[pymethods]
impl CommandGroup {
    #[new]
    fn new(pid: i32) -> PyResult<Self> { if pid <= 1 { return Err(PyValueError::new_err("expected a child process group ID")); } Ok(Self { pid }) }

    fn __enter__(&self) { COMMAND_GROUPS.lock().unwrap().push(self.pid); }

    #[pyo3(signature = (*_exc_info))]
    fn __exit__(&self, _exc_info: &Bound<'_, PyTuple>) { COMMAND_GROUPS.lock().unwrap().retain(|&pid| pid != self.pid); }
}

#[cfg(unix)]
fn signal_groups(signal: i32) {
    for &pid in COMMAND_GROUPS.lock().unwrap().iter() { unsafe { libc::killpg(pid, signal); } }
    unsafe { libc::killpg(libc::getpid(), signal); }
}

#[pyfunction]
#[pyo3(signature = (connection_file, target, factory, loop_factory, owns_process_group, parent_pid))]
fn run_kernel<'py>(
    py: Python<'py>, connection_file: String, target: Py<PyAny>, factory: Py<PyAny>, loop_factory: Py<PyAny>, owns_process_group: bool, parent_pid: i32
) -> PyResult<Bound<'py, PyAny>> {
    let interrupt = KernelInterrupter::default();
    let parent = PyLanguageSession::new(py, target)?;
    let signal = py.import("signal")?;
    let signal_router = Py::new(py, SignalRouter { interrupt: interrupt.clone(), code: parent.code.clone() })?;
    signal.call_method1("signal", (signal.getattr("SIGINT")?, signal_router))?;
    // `signal.signal` only works on the main thread.
    let _ = MAIN_THREAD.set(thread_ident(py)?);
    let language = PyLanguage { parent, factory: Arc::new(factory), loop_factory: Arc::new(loop_factory) };
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        #[cfg(unix)]
        let result = if owns_process_group {
            tokio::select! {
                result = kernmini::run_kernel_with_interrupter(connection_file, language, interrupt) => result,
                _ = async {
                    loop {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                        if unsafe { libc::getppid() } != parent_pid { break }
                    }
                } => Ok(()),
            }
        } else { kernmini::run_kernel_with_interrupter(connection_file, language, interrupt).await };
        #[cfg(not(unix))] let result = kernmini::run_kernel_with_interrupter(connection_file, language, interrupt).await;
        #[cfg(unix)]
        if owns_process_group {
            if let Err(error) = &result { eprintln!("kernel failed: {error}"); }
            signal_groups(libc::SIGTERM);
            time::sleep(std::time::Duration::from_millis(60)).await;
            signal_groups(libc::SIGKILL);
        }
        result.map_err(py_error)?;
        Ok(())
    })
}

/// Write a kernel.json for `argv` (which must include '{connection_file}') and install it; returns the destination.
#[pyfunction]
#[pyo3(signature = (name, argv, display_name, language, user=true, prefix=None, **spec_kw))]
#[allow(clippy::too_many_arguments)]
fn install_kernelspec(
    py: Python<'_>, name: &str, argv: Vec<String>, display_name: &str, language: &str, user: bool, prefix: Option<PathBuf>, spec_kw: Option<&Bound<'_, PyDict>>
) -> PyResult<PathBuf> {
    let _ = user; // Kept for compatibility: installs go under `prefix`, or else to the user data directory.
    let extra = match spec_kw.map(|kw| py_to_json(py, kw.as_any())).transpose()? { Some(Value::Object(map)) => map, _ => serde_json::Map::new() };
    kernmini::install_kernelspec(name, &argv, display_name, language, extra, prefix.as_deref()).map_err(py_error)
}

/// Copy an existing kernelspec directory (kernel.json plus any assets) into place; returns the destination.
#[pyfunction]
#[pyo3(signature = (src_dir, name, user=true, prefix=None))]
fn install_kernelspec_dir(src_dir: PathBuf, name: &str, user: bool, prefix: Option<PathBuf>) -> PyResult<PathBuf> {
    let _ = user; // Kept for compatibility: installs go under `prefix`, or else to the user data directory.
    kernmini::install_kernelspec_dir(&src_dir, name, prefix.as_deref()).map_err(py_error)
}
#[pymodule]
fn _native(module: &Bound<'_, PyModule>) -> PyResult<()> {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime.enable_all().worker_threads(2);
    pyo3_async_runtimes::tokio::init(runtime);
    crate::python_dap::register(module)?;
    crate::python_worker::register(module)?;
    module.add_class::<CommandGroup>()?;
    module.add("KernelError", module.py().get_type::<KernelError>())?;
    module.add_function(wrap_pyfunction!(run_kernel, module)?)?;
    module.add_function(wrap_pyfunction!(install_kernelspec, module)?)?;
    module.add_function(wrap_pyfunction!(install_kernelspec_dir, module)?)?;
    module.add("__version__", env!("CARGO_PKG_VERSION"))?;
    Ok(())
}
