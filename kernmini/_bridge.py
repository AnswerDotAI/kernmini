import asyncio, contextvars, threading, time
from contextlib import closing, contextmanager, nullcontext
from types import coroutine
from fastcore.aio import maybe_await
from ._concur import _subshell, sidecar, subshell

__all__ = ["user_code", "await_user_code"]

_current = contextvars.ContextVar("kernmini.execution", default=None)
_kernel = None


def set_kernel_sink(sink):
    "Publish messages sent outside any execution through `sink`, which has no parent"
    global _kernel
    _kernel = sink


def run_loop(loop, fut=None):
    "Run `loop` until `fut` is done (forever if None), re-entering after a `SystemExit` escapes a task, which asyncio raises out of the loop"
    while True:
        try: return loop.run_until_complete(fut) if fut is not None else loop.run_forever()
        except SystemExit:
            if fut is not None and fut.done(): raise


@contextmanager
def session_loop(loop_factory):
    with asyncio.Runner(loop_factory=loop_factory) as runner:
        loop = runner.get_loop()
        asyncio.set_event_loop(loop)
        try: yield loop
        finally: asyncio.set_event_loop(None)


@contextmanager
def child_loop(loop_factory):
    "One event loop for all subshells, alive between turns."
    loop = loop_factory()
    def serve():
        with session_loop(lambda: loop): run_loop(loop)
    thread = threading.Thread(target=serve, name='kernmini-subshells')
    # A subshell's injected KeyboardInterrupt can only take effect when sleep returns to Python.
    original_sleep, step = time.sleep, 0.05
    def sleep(seconds, /):
        if threading.current_thread() is not thread or not step < seconds <= threading.TIMEOUT_MAX: return original_sleep(seconds)
        end = time.monotonic() + seconds
        while (remaining := end - time.monotonic()) > 0: original_sleep(min(remaining, step))
    thread.start()
    time.sleep = sleep
    try: yield loop
    finally:
        time.sleep = original_sleep
        loop.call_soon_threadsafe(loop.stop)
        thread.join()


class _IOPub:
    def send(self, msg_type, parent=None, content=None, metadata=None, ident=None, buffers=None, **kwargs):
        sink = _current.get() or _kernel
        if sink is not None: sink.publish(msg_type, content or kwargs, metadata or {}, ident, buffers or [])


class NativeKernel:
    def __init__(self, target): self.target,self.iopub = target,_IOPub()
    def subshell(self): return subshell()
    def sidecar(self): return sidecar()

    def stream(self, name, text):
        sink = _current.get()
        if sink is not None: sink.stream(name, text)

    def request_input(self, prompt, password=False):
        sink = _current.get()
        if sink is not None: return sink.input(prompt, password)
        from ._native import KernelError
        error = KernelError('input requested outside an execution')
        error.kind = 'Unavailable'
        raise error

    def current_parent(self):
        sink = _current.get()
        return sink.parent() if sink is not None else {}

    def current_metadata(self):
        sink = _current.get()
        return sink.metadata() if sink is not None else {}

    def get_parent(self, channel=None): return self.current_parent()
    @property
    def comm_manager(self): return self.target.comm_manager


def user_code():
    "Context manager for a shell's synchronous user code. kernmini interrupts code inside it by raising `KeyboardInterrupt`."
    sink = _current.get()
    return nullcontext() if sink is None else sink


@coroutine
def await_user_code(value):
    "Await a user result, marking the thread as interruptible only while the coroutine is running."
    __tracebackhide__ = True
    with closing(maybe_await(value)) as it:
        step, arg = it.send, None
        while True:
            try:
                with user_code(): yielded = step(arg)
            except StopIteration as stop: return stop.value
            try: arg, step = (yield yielded), it.send
            except GeneratorExit: raise
            except BaseException as e: arg, step = e, it.throw


async def create_shell(factory):
    target = await maybe_await(factory())
    if hasattr(target, 'bind_kernel'): target.bind_kernel(NativeKernel(target))
    return target


async def execute(target, sink, code, **kwargs):
    "Run one Python execution with its task-local routing and capture context."
    token = _current.set(sink)
    subshell_token = _subshell.set(sink)
    try:
        sink.started(asyncio.current_task())
        return await target.execute(code, **kwargs)
    finally:
        _subshell.reset(subshell_token)
        _current.reset(token)


def request(target, method, content):
    if (fn := getattr(target, method, None)) is None: return
    if method in ('complete', 'inspect'): return fn(**content)
    async def on_loop(): return await maybe_await(fn(**content))
    return on_loop()


async def shutdown(target):
    if hasattr(target, "shutdown"): await maybe_await(target.shutdown())


async def set_env(target, env):
    "Update the shell's environment, or return False if it has no `set_env`"
    if not hasattr(target, "set_env"): return False
    await maybe_await(target.set_env(env))
    return True


async def message(target, sink, msg_type, content, buffers):
    token = _current.set(sink)
    try:
        if not hasattr(target, "message"): return
        with getattr(target, "output_context", nullcontext)(): await maybe_await(target.message(msg_type, content, buffers))
    finally: _current.reset(token)
