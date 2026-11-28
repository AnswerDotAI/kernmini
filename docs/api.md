---
title: API reference
description: Running a Python shell as a Jupyter kernel, subshells, worker threads, and kernelspec installation
module: kernmini
---

`kernmini` runs a Rust ZMTP transport and Jupyter wire-protocol engine in front of any Python shell object. Supply a shell factory implementing `execute` (and optional `complete`, `inspect`, `is_complete`, `history`, and `comm_*` methods) and hand it to `run_kernel`.

## Running a kernel

`run_kernel` starts the Rust transport on the ports in `connection_file`, instantiates the shell via `shell_factory`, and runs until shutdown. If `loop_factory` is omitted, `kernmini` uses `loopmini.new_event_loop` when installed and falls back to `asyncio.new_event_loop`.

```python
class EchoShell:
    def __init__(self):
        self.stream = None

    def execute(self, code, **kw):
        self.stream("stdout", code)

run_kernel(connection_file, EchoShell)
```

{{< doc run_kernel >}}

{{< doc KernelError >}}

## Subshells and sidecars

Inside a cell running under a `kernmini` kernel, `subshell` opens a temporary subshell for inbound `execute_request` messages from the same client session and deletes it on exit. `sidecar` routes them through the kernel's persistent `"sidecar"` subshell instead.

```python
with sidecar():
    wait_for_external_event()

with subshell():
    run_nested_interaction()
```

{{< doc kernmini.concur.subshell >}}

{{< doc kernmini.concur.sidecar >}}

## Dedicated interpreter thread

`ThreadWorker` owns a synchronous interpreter state on one dedicated OS thread and exposes async `call` and `shutdown` methods while propagating the caller's `contextvars` for output routing.

{{< doc ThreadWorker >}}

{{< doc ThreadWorker.start >}}

{{< doc ThreadWorker.call >}}

{{< doc ThreadWorker.shutdown >}}

## Installing kernelspecs

{{< doc install_kernelspec >}}

{{< doc install_kernelspec_dir >}}
