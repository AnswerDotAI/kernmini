"""Run any Python shell object as a Jupyter kernel over a Rust ZMTP transport and wire-protocol engine.

Supply a `shell_factory` whose instance implements `kernel_info` and async `execute` (plus optional `complete`, `inspect`, `is_complete`, `history`, and `comm_*` methods) and hand it to `run_kernel`. If `loop_factory` is omitted, `kernmini` uses `loopmini.new_event_loop` when installed and falls back to `asyncio.new_event_loop`.

```python
class EchoShell:
    def __init__(self): self.kernel = None
    def bind_kernel(self, kernel): self.kernel = kernel
    def kernel_info(self): return dict(implementation="echo", language_info=dict(name="echo", version="1"))
    async def execute(self, code, **kwargs):
        self.kernel.stream("stdout", code)
        return {}

run_kernel(connection_file, EchoShell)
```

Transport and protocol errors map to `KeyboardInterrupt` (interruption), `TimeoutError`, `ValueError`, `OSError`, or `KernelError`.
"""
# - title: API reference

import asyncio, os
from contextlib import nullcontext

from ._bridge import child_loop as _child_loop, create_shell as _create_shell, run_loop as _run_loop, session_loop as _session_loop
from ._native import __version__

__all__ = [
    "__version__",
    "run_kernel", "user_code", "await_user_code", "CommandGroup", "KernelError",
    "subshell", "sidecar",
    "ThreadWorker",
    "install_kernelspec", "install_kernelspec_dir",
]


def _default_loop_factory():
    try: from loopmini import new_event_loop
    except ImportError: return asyncio.new_event_loop
    return new_event_loop


"""## Running a kernel

`run_kernel` starts the Rust transport on the ports in `connection_file`, instantiates the shell via `shell_factory`, and runs until shutdown. Use `with user_code():` for synchronous calls and `await await_user_code(value)` for their results. Interrupts raise `KeyboardInterrupt` during synchronous work and cancel the task while it waits.
"""


def run_kernel(
    connection_file: str | os.PathLike, # Path to the Jupyter JSON connection file
    shell_factory,                      # Zero-arg callable (sync or async) returning a shell object
    *,
    loop_factory=None,                  # Optional asyncio loop factory (defaults to `loopmini.new_event_loop` if installed)
    own_process_group: bool = False,    # Move into own POSIX process group and exit cleanly if parent dies
    subshells: bool = False,            # Enable JEP 91 child subshells on a shared background event loop
) -> None:
    "Run a Python shell factory as a Jupyter kernel until shutdown."
    from ._native import run_kernel as run_native
    owns_process_group, parent_pid = False, 0
    if os.name == 'posix':
        parent_pid = os.getppid()
        if own_process_group and os.getpgrp() != os.getpid():
            try: os.setpgid(0, 0)
            except OSError: pass
        owns_process_group = own_process_group and os.getpgrp() == os.getpid()
    if loop_factory is None: loop_factory = _default_loop_factory()
    async def run():
        shell = await _create_shell(shell_factory)
        await run_native(connection_file, shell, shell_factory, children, owns_process_group, parent_pid)
    child_ctx = _child_loop(loop_factory) if subshells else nullcontext()
    with _session_loop(loop_factory) as loop, child_ctx as children: return _run_loop(loop, loop.create_task(run()))


from ._bridge import user_code, await_user_code
from ._native import CommandGroup, KernelError


"""## Subshells and sidecars

Inside a cell running under a `kernmini` kernel, `subshell` opens a temporary subshell for inbound `execute_request` messages from the same client session and deletes it on exit. `sidecar` routes them through the kernel's persistent `"sidecar"` subshell instead. Both helpers require a cell on the main shell. Child sessions share one event loop on a separate thread. The helpers wait synchronously, so calling them on that loop would block the routed execution.

```python
with sidecar(): wait_for_external_event()
with subshell(): run_nested_interaction()
```
"""

from ._concur import subshell, sidecar


"""## Dedicated interpreter thread

`ThreadWorker` owns a synchronous interpreter state on one dedicated OS thread and exposes async `call` and `shutdown` methods while propagating the caller's `contextvars` for output routing.
"""

from ._native import ThreadWorker


"""## Installing kernelspecs"""

from ._native import install_kernelspec, install_kernelspec_dir
