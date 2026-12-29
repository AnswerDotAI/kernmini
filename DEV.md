# Developer guide

kernmini is one Rust kernel engine with two language boundaries: native Rust traits and a separate PyO3 binding crate. There is no separate Python protocol engine.

## Development setup

In a uv workspace, run `ws-sync` after cloning or changing dependency metadata. Rebuild the editable extension after Rust changes:

```bash
cargo develop
pytest -q
```

`Cargo.toml` is the version source. The published `kernmini` crate has no Python dependency. The unpublished `kernmini-py` crate in `py/` builds `kernmini._native`. `cargo develop` and bare `cargo test` share the ordinary library builds; unit tests compile a separate `cfg(test)` executable.

## Rust architecture

The engine owns connection loading, ZMTP transport, HMAC-signed Jupyter messages, duplicate-signature rejection, shell/control routing, IOPub, stdin, heartbeat, execution scheduling, interruption, subshells, and shutdown.

Synchronous interpreters can use `ThreadWorker` without another language trait. It owns only thread startup, closure dispatch, replies and shutdown; language adapters retain interruption and all language semantics. Rustygate's Luau adapter and miniapl use it.

Router and heartbeat peers are independent connection tasks. Ordinary peer EOF removes any router registration and ends silently; genuine I/O, handshake, and protocol failures are reported on kernel stderr.

The language boundary has two levels:

- `Language` supplies the parent `LanguageSession` and creates independent child sessions.
- `LanguageSession` supplies kernel metadata, execution, completion, inspection, completeness, history, comms, debugging, and shutdown.

A `LanguageSession` is also a `Language` with that one session and no subshells, so a language without subshells passes its session straight to `run_kernel`. `run_kernel_blocking` runs a kernel on its own Tokio runtime, for a program that has none, after awaiting the future that starts its language.

### Errors

Public operations and language traits return `kernmini::Result<T>`. Its `Error` has an inspectable `kind()`, a diagnostic, and a standard `source()` chain. `context(...)` adds a diagnostic without changing the kind; `caused_by(...)` retains an underlying error. Errors are cloneable so one connection failure can complete several pending requests without losing its cause.

The kinds are `Interrupted`, `Closed`, `TimedOut`, `Unavailable`, `InvalidInput`, `Io`, `Protocol`, and `Adapter`. They describe the failure, not a universal recovery policy: a lost client and a stopped interpreter both close a resource but require different actions. A timeout does not imply that a remote operation was never performed. Use `Error::adapter(error)` for a foreign language implementation's operational failure; non-Send interpreter errors must become owned diagnostics before crossing a thread boundary.

An executed program's exception is still a `LanguageError` inside `Ok(ExecuteOutcome)`, not an operational `Err`. `WireError` remains the detailed Jupyter codec error and is retained as the cause of higher-level protocol errors. Failed DAP responses remain response values, not transport errors.

The Python boundary maps interruption to `KeyboardInterrupt`, timeouts to `TimeoutError`, invalid input to `ValueError`, and I/O failures to `OSError` (with the OS error number when available). Other operational errors raise `kernmini.KernelError`, a `RuntimeError` subclass. Converted exceptions carry a `kind` attribute with the Rust kind's name, such as `Closed` or `Protocol`; underlying Python exceptions are retained as causes.

Ordinary adapter request failures produce an error reply and idle rather than silently ending the shell. A closed language service is fatal and reaches the kernel runner. Listener, shell-task, interrupt-handler, and output-pump failures also reach their owner. A client's failed reply connection does not terminate the kernel. Output submission still means enqueueing, not subscriber acknowledgement.

Each shell session is driven by one scheduler object which owns its queue, active execution, hold, and interruption state. Shared transport and language handles live in its services object. `Shells` owns every running session, routes shell requests to them and answers control requests. Output from executions and comm handlers uses the same event pump, so stream, display, buffer, flush, and parent-routing behavior cannot diverge between the two paths.

An execute receives an `ExecutionContext`. It emits streams, publishes Jupyter messages (including display updates and clears), requests stdin, observes or registers for interruption, and opens subshell routes. The engine converts these events into correctly parented Jupyter messages.

`run_kernel` installs Tokio SIGINT handling. `run_kernel_with_interrupter` lets an embedding host supply its own `KernelInterrupter`.

Kernel developers choose the Jupyter interrupt mechanism in their kernelspec. Set `"interrupt_mode": "message"` to receive `interrupt_request` on the control channel; omitting it selects signal mode. Both routes use the same language interruption handler on Unix. On Windows, use message mode: kernmini does not watch Jupyter's `JPY_INTERRUPT_EVENT` handle. The Python shell's optional native `interrupt()` hook works with message mode on every platform.

`DapClient` is independent of the kernel engine and reusable by any language adapter. It owns DAP's `Content-Length` TCP framing, sequence allocation, pending responses, timeouts, asynchronous events, and connection teardown. The language adapter owns debugger startup and language-specific request handling.

`install_kernelspec` writes a `kernel.json`. `install_kernelspec_dir` copies a kernelspec directory. Both replace any kernelspec of the same name in `share/jupyter/kernels` under a prefix, or else in the user Jupyter data directory. `JUPYTER_DATA_DIR` overrides the user directory. The Python functions of the same names wrap them. Their `user` parameter is accepted and ignored.

## Python adapter

The public Python `kernmini.run_kernel(connection_file, shell_factory)` is synchronous. It uses loopmini when available, falls back to the standard asyncio loop, and accepts an explicit `loop_factory`. `_native.run_kernel` is the underlying awaitable used by the wrapper.

The factory takes no arguments and may return a shell directly or an awaitable shell. It runs on each session's owning loop, creating the parent shell once and, when `subshells=True`, a new shell on each child session. Initialization completes before that session serves requests. Shared language state belongs in the factory closure, as ipymini does for its namespace.

A Python shell provides:

- `kernel_info()`: implementation, version, banner, `language_info` and optional `supported_features`.
- `execute(code, silent=, store_history=, user_expressions=, allow_stdin=, execution_count=)`: an awaitable returning optional `result`, `result_metadata`, `error`, `user_expressions`, and `payload`.

The adapter uses optional capabilities when present:

- `bind_kernel(kernel)` provides the kernel proxy with `stream(name, text)`, `request_input(prompt, password=False)`, `iopub.send(msg_type, content=..., metadata=..., ident=..., buffers=...)`, `current_metadata()`, `current_parent()` / `get_parent()`, `subshell()`, `sidecar()`, and `comm_manager` (forwarded from the shell).
- `output_context()` wraps output from comm handlers.
- `complete` and `inspect` run on Tokio blocking workers so they can answer while a cell occupies the session's event loop. Use synchronous handlers for this. If a handler returns an awaitable, kernmini awaits it on the session loop. `is_complete` and `history` run on that loop. Omitted services use the same default replies as Rust sessions.
- `debug_request` provides language-specific DAP integration; shells publish live DAP events through `kernel.iopub.send("debug_event", content=event)` and may use `kernmini._native.DapClient` as the shared transport.
- `comm_info` and `message` provide the language's comm manager and incoming comm dispatch. Both may be synchronous or awaitable. Kernmini knows nothing about IPython or ipymini comm objects.
- `interrupt()` is a synchronous native-language interrupt hook, called on a thread of its own instead of cancelling Python execution. It must be thread-safe and return promptly; it should signal the interpreter, not queue behind its execution.
- `shutdown()` runs on the shell's owning loop before that loop stops. It may be synchronous or awaitable.
- `set_env(env)` updates environment variables from a `set_env_request` dict mapping names to string values or `None`. It may be synchronous or awaitable; omitting it replies `SetEnvNotSupported`.

Python adapters for synchronous native interpreters can use the same `ThreadWorker` as Rust:

```python
from kernmini import ThreadWorker

worker = await ThreadWorker.start(create_interpreter, stack_size=64*1024*1024)
result = await worker.call(lambda interpreter: interpreter.execute(code))
await worker.shutdown()
```

The factory and callbacks run on one dedicated thread; shutdown releases the worker's interpreter reference on that thread. `name=` names the thread; `stack_size=` is in bytes and defaults to the OS thread default. Each callback carries its caller's contextvars, so stream, display and stdin callbacks retain the active execution's routing. Callbacks are synchronous; cancelling the awaiting task does not stop an in-progress native call. A shell's `shutdown()` should explicitly free native resources through `worker.call(...)`, then await `worker.shutdown()`.

The parent shell runs on the main thread. All child shells share one persistent asyncio loop on a second thread. Their tasks can share loop-bound clients across sessions and overlap at `await` points. Synchronous code blocks its loop until it returns or yields. Session queues, output contexts and interruption state remain separate. Tokio drives the protocol independently.

A `SystemExit` raised inside a task leaves the loop rather than the task, so `kernmini._bridge.run_loop` drives every loop and re-enters it: user code cannot end the kernel.

`pyo3-async-runtimes` bridges Python awaitables onto their owning loop. kernmini runs its Python calls on Tokio's blocking threads. Its worker threads, which serve heartbeats and control requests, never wait for the GIL. A cell that holds the GIL in C code then delays only the requests that need Python.

A Python shell wraps synchronous calls in `with kernmini.user_code():` and awaits their results with `await kernmini.await_user_code(value)`. Each coroutine step enters `user_code()` and exits before suspension. A sibling can then use the same thread without receiving the first task's interrupt. Without an `interrupt()` hook, kernmini delivers each interrupt request in one of three ways:

- Code inside `user_code()` gets `KeyboardInterrupt`. On the main thread, kernmini sends SIGINT. Its SIGINT handler raises the exception. SIGINT also ends a blocking system call such as `time.sleep`. On the shared child thread, kernmini injects the exception with `PyThreadState_SetAsyncExc`.
- An interrupt that arrives before the block starts raises `KeyboardInterrupt` as the block is entered.
- Outside `user_code()`, kernmini cancels the execution's task when its event loop next runs. The task gets `CancelledError` at its next `await`.

Every request is delivered. A second interrupt reaches code that caught the first. Any SIGINT that kernmini didn't send, such as Ctrl-C in a terminal, interrupts the whole kernel, as `interrupt_request` does. An interrupted execution that ends in `CancelledError`, or in a `KeyboardInterrupt` the shell didn't catch, gets a `KeyboardInterrupt` reply. Arbitrary C code cannot be interrupted safely without its own interrupt API; native adapters use the hook to call that API.

## Execution and concurrency

Each language session owns a serial execute queue. Non-execute requests can pass a running cell. Python handlers on the session loop must wait for synchronous code to yield. Native code holding the GIL also delays Python handlers on other threads.

Each session has one execution count, which the shell scheduler keeps. It starts at 1. An execute that stores history and isn't silent takes the count and advances it. Every other execute, and every reply that reports a count, uses the count unchanged. This is IPython's numbering. A language reads the count of its execution from `ExecutionContext::execution_count`, for its own `execute_result` messages and history. The Python adapter passes it to `execute` as `execution_count`, and ipymini sets IPython's counter from it.

Two execute metadata extensions are supported:

- `priority` is numeric and defaults to zero. Higher-priority queued cells run first; active execution is never preempted.
- `hold: true` emits `execute_input` and parks the queue until a control `release_request` arrives (optional `metadata` object in `release_request` is attached to the released `execute_reply`). Strictly higher-priority work may pass the hold. An error release or interrupt engages ordinary stop-on-error behavior.

`KERNMINI_HOLD_TIMEOUT` is the hold backstop in seconds and defaults to 3600.

An explicit `subshell_id` on a shell request creates that named subshell when missing, then routes the request there. `create_subshell_request` also accepts an optional `subshell_id`; a supplied ID makes explicit creation idempotent. Only the main shell can use `kernmini.subshell()` to route later requests from its client session through a temporary child, or `kernmini.sidecar()` to route through the persistent named `sidecar` subshell.

`delete_subshell_request` interrupts the subshell, then replies once its active execution has ended. Leaving `kernmini.subshell()` deletes its temporary subshell the same way, without the interrupt. The router keeps serving other requests during session initialization and deletion. A blocking child can delay other children, including their teardown.

Control `set_env_request` takes `{"env": {"KEY": "val" | null}}`, calls `LanguageSession::set_env`, and replies `set_env_reply` without emitting IOPub status; string values set variables and `null` unsets them. Languages that do not implement `set_env` return `ErrorKind::Unavailable`, which replies with `SetEnvNotSupported`.

## Kernel operations

Kernel operations let a client get tool schemas, call a tool or evaluate expressions without sending source code in the kernel's language. Rustygate uses them to run an AI turn's tools and `$` references in any kernel. Languages implement the operations. Kernmini only reports which ones a language supports.

An operation is an `execute_request` with empty `code`. Its `metadata` has one key, named after the operation. The key's value holds the parameters:

- `{"schemas": ["f", "g.h"]}` asks for the schemas of the named tools. Each name is the expression that names a tool, such as `f` or `g.h`.
- `{"call": {"name": "g.h", "args": {"x": 1}}}` calls a tool. The language converts the JSON arguments to the types the tool expects, and waits for an asynchronous result.
- `{"eval": ["x", "len(y)"]}` evaluates expressions. Awaitable results aren't awaited.

Clients send operations with `store_history: false`, `silent: false` and `stop_on_error: false`. An operation then doesn't advance the execution count. A failed operation doesn't abort queued cells.

A language lists the operations it implements in `KernelInfo::supported_features`. Kernmini reports them in `kernel_info_reply`'s `supported_features`, together with its own `kernel subshells` and `debugger` entries. A Python shell returns the list as `supported_features` in its `kernel_info()` dict. Clients send an operation only to a kernel that lists it.

Each operation publishes its result on IOPub:

- `schemas` publishes one `execute_result`. Its `application/json` maps each requested name to the tool's schema, or to an error message when the name doesn't resolve to a callable. A schema has `name`, `description` and `parameters`. `name` is the requested name. `parameters` is a JSON Schema object.
- `call` publishes the tool's prints and displays as usual, then its return value as one `execute_result`. The tool result is every output of the execute, in order. A tool gives text plus images by displaying the images and returning the text. An exception gives the usual `error` message and error reply.
- `eval` publishes one `execute_result`. Its `application/json` maps each expression to a record in the format of a `user_expressions` reply: `{"status": "ok", "data": ..., "metadata": ...}`, or `{"status": "error", "ename": ..., "evalue": ..., "traceback": [...]}`. An `ok` record's `metadata` may give the value's type name in the kernel's language as `type`.

`call` results and `eval` values are formatted for a reader, not as source. A string is its text in `text/plain`, Markdown uses `text/markdown`, and binary data such as an image or a PDF is base64 text under its MIME type. An output or record whose `metadata` has `full: true` must not be truncated. ipymini sets it for any value whose class sets `full = True`, as fastcore's `Safe` and `FullString` and aidialog's `FullResponse` do.

## Output and stdin

`ExecutionContext` is the single output boundary. Native async producers call `emit(LanguageEvent).await`; producers on synchronous execution threads call `emit_blocking(LanguageEvent)`. Both return an error if the output channel has closed. The Python callbacks release the GIL while sending. The Rust engine associates every stream, published message, buffer, and stdin request with its execution before sending it over IOPub or stdin. The PyO3 adapter keeps the current context in a ContextVar so Python callbacks and IPython comm handlers reach the correct sink.

The engine gives the parent session a parentless context at startup, through `LanguageSession::set_kernel_context`. The Python adapter publishes comm messages through it when no execution is current, such as messages from a task that an extension starts with the kernel. These messages carry an empty parent header.

`KERNMINI_IOPUB_QMAX` bounds each execution's event queue and each IOPub peer's outgoing queue, in messages, and defaults to 10000. Full queues wait for space instead of dropping events; a slow direct IOPub subscriber can slow execution. This is not an output-byte limit. Environment configuration is read once when the kernel starts and shared by its parent and child sessions.

The existing output pump drains at most one queue capacity per batch and joins adjacent same-name stream events with `String::push_str`. It never waits to fill a batch or merges across stream-name changes, published messages, input, or flush markers. Flush preserves event order through publication; it does not acknowledge subscriber receipt.

`input()` returns `Interrupted` when its execution is cancelled, including during shutdown. Cancellation is recorded before waking input, and applies while waiting for the stdin peer, sending the prompt, or awaiting its reply. A lost stdin peer instead returns `Closed`; an empty reply is a successful empty string. Input forbidden by `allow_stdin` or requested outside execution returns `Unavailable`. These errors do not depend on the timing of a separate language interrupt handler. A gateway's frontend disconnect is not necessarily a kernel-peer disconnect; that policy remains with the gateway.

## Lifecycle

On Unix, the Python wrapper may place a standalone kernel in its own process group before initializing its shell factory. On shutdown it terminates that group after protocol cleanup so user-created subprocesses do not survive the kernel. It captures the original parent PID before initialization and watches it once the engine starts. Embedders can pass `own_process_group=False` to avoid changing or terminating their host process group.

On Windows, `own_process_group` has no effect. Protocol shutdown and language cleanup still run, but kernmini does not monitor parent death or terminate descendant processes. Windows wheels are built for x64 and ARM64 on CPython 3.11–3.14; integration tests run on Linux.

Each Python session runs its own `shutdown()` on its loop. Kernel shutdown signals all sessions before waiting for them: a child cannot tear down while its sibling is blocking their shared loop. The Python runner closes both loops through `asyncio.Runner` and joins the child thread.

## Tests

`pytest -q` runs the protocol tests and local IPython integration tests:

- a Python echo shell through the public PyO3 runner;
- a pure Rust echo language, implemented entirely in the example binary, through the crate API;
- an IPython shell through the Python adapter.

`ConKernelClient` launches each kernel and manages its Jupyter requests, replies, IOPub messages, stdin, and shutdown. Tests use live protocol events to synchronize concurrent behavior rather than sleeps or hand-written socket draining. Standalone Rust tests cover wire framing and language interruption primitives. A Python integration test drives a real debugpy session through the DAP transport directly, since that transport is the subject of the test.

`tests/test_ipymini.py` contains the IPython tests and their kernel launcher. Run these locally with the workspace's `ipymini` checkout. Kernmini CI does not install `ipymini` and runs `pytest -q --ignore=tests/test_ipymini.py`.

Release kernmini before ipymini. Ipymini depends on released kernmini from PyPI. Run ipymini's full protocol and behavior suite locally with both workspace checkouts:

```bash
cd ../ipymini
pytest -q
```

Run `cargo test` for the pure Rust surface and `chkstyle` after Python edits.
