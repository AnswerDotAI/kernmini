"The real ipymini language adapter hosted directly by kernmini and driven by ConKernelClient."

import asyncio, os, sys, time

import pytest
from conkernelclient import JmsgQueues, run_kernel
from jupywire.ops import parent_id

from test_kernel_echo import _busy, _one, _pubs, _run, _until_stream


IPYTHON_ARGV = [sys.executable, __file__, '{connection_file}']


@pytest.mark.asyncio
@pytest.mark.parametrize('capacity', [1, 64])
async def test_output_backpressure(capacity):
    env = os.environ | dict(KERNMINI_IOPUB_QMAX=str(capacity))
    async with run_kernel('rust-ipython', IPYTHON_ARGV, env=env) as (_, kc):
        msgs = await _run(kc, """import sys
from IPython.display import display, clear_output
for i in range(1000): print(i)
display('boundary')
print('err', file=sys.stderr)
clear_output(wait=True)
print('tail')""")
        pubs = _pubs(msgs)
        split = next(i for i,m in enumerate(pubs) if m['msg_type'] == 'display_data')
        text = ''.join(m['content']['text'] for m in pubs[:split] if m['msg_type'] == 'stream')
        assert text == ''.join(f'{i}\n' for i in range(1000))
        assert [m['msg_type'] for m in pubs[split:]] == ['display_data', 'stream', 'clear_output', 'stream', 'status']
        assert pubs[split+1]['content'] == dict(name='stderr', text='err\n')
        assert pubs[split+2]['content'] == dict(wait=True)
        assert pubs[split+3]['content'] == dict(name='stdout', text='tail\n')
        assert _one(msgs, 'execute_reply')['content']['status'] == 'ok'


@pytest.mark.asyncio
async def test_ipython_story():
    async with run_kernel('rust-ipython', IPYTHON_ARGV) as (_, kc):
        qs = JmsgQueues(kc)

        info = await kc.cmd.kernel_info(timeout=30)
        assert info['content']['implementation'] == 'ipymini'
        assert 'kernel subshells' in info['content']['supported_features']

        msgs = await _run(kc, "x = 41\nprint('ready')\nx + 1")
        reply, pubs = _one(msgs, 'execute_reply'), _pubs(msgs)
        assert reply['content']['status'] == 'ok'
        assert _one(msgs, 'execute_input')['content']['execution_count'] == 1
        assert [(m['content']['name'], m['content']['text']) for m in pubs if m['msg_type'] == 'stream'] == [('stdout', 'ready\n')]
        assert _one(msgs, 'execute_result')['content']['data']['text/plain'] == '42'

        child = 'sidecar'
        msgs = await _run(kc, 'x + 1', subshell_id=child)
        reply, result = _one(msgs, 'execute_reply'), _one(msgs, 'execute_result')
        assert reply['content']['status'] == 'ok' and reply['content']['execution_count'] == 1
        assert result['content']['data']['text/plain'] == '42' and result['parent_header']['subshell_id'] == child
        assert (await kc.ctl.list_subshell(timeout=5))['content']['subshell_id'] == [child]
        created = await kc.ctl.create_subshell(subshell_id=child, timeout=5)
        again = await kc.ctl.create_subshell(subshell_id=child, timeout=5)
        assert created['content'] == again['content'] == dict(status='ok', subshell_id=child)
        assert (await kc.ctl.delete_subshell(subshell_id=child, timeout=5))['content']['status'] == 'ok'
        assert (await kc.ctl.list_subshell(timeout=5))['content']['subshell_id'] == []
        assert (await kc.ctl.delete_subshell(subshell_id='', timeout=5))['content']['status'] == 'error'

        caller = kc.run("import asyncio\nfrom ipymini import sidecar\nloop = asyncio.get_running_loop()\ngate2 = asyncio.Event()\nwith sidecar():\n"
            "    print('sidecar ready', flush=True)\n    await asyncio.wait_for(gate2.wait(), 5)", timeout=10)
        caller_msgs = await _until_stream(caller, 'sidecar ready\n')
        routed = await kc.reply('loop.call_soon_threadsafe(gate2.set)', timeout=5)
        caller_msgs += [m async for m in caller]
        assert routed['content']['status'] == _one(caller_msgs, 'execute_reply')['content']['status'] == 'ok'
        assert routed['content']['execution_count'] == 1
        assert (await kc.ctl.list_subshell(timeout=5))['content']['subshell_id'] == ['sidecar']

        msgs = await _run(kc, "print(input('Name: '))", on_stdin=lambda _: 'Ada')
        assert _one(msgs, 'execute_reply')['content']['status'] == 'ok'
        assert any(m['msg_type'] == 'stream' and m['content']['text'] == 'Ada\n' for m in msgs)

        complete = await kc.cmd.complete(code='x.rea', cursor_pos=5, timeout=5)
        assert any(match.endswith('real') for match in complete['content']['matches'])
        inspect = await kc.cmd.inspect(code='x', cursor_pos=1, detail_level=0, timeout=5)
        assert inspect['content']['found'] and 'int' in inspect['content']['data']['text/plain']
        complete_code = await kc.shell_request('is_complete_request', code='for i in range(2):', timeout=5)
        assert complete_code['content'] == {'status': 'incomplete', 'indent': '    '}
        history = await kc.cmd.history(hist_access_type='tail', output=False, raw=True, n=1, timeout=5)
        assert history['content']['history'][-1][-1] == "print(input('Name: '))"

        task_id = kc.new_msg_id()
        created = await _run(kc, "import asyncio\nbackground_gate = asyncio.Event()\nasync def later():\n    await background_gate.wait()\n"
            "    print('background')\n    return x + 1\ntask = asyncio.create_task(later())", msg_id=task_id)
        assert not any(m['msg_type'] == 'stream' and m['content']['text'] == 'background\n' for m in created)
        awaited = await _run(kc, 'background_gate.set()\nawait task')
        assert _one(awaited, 'execute_reply')['content']['status'] == 'ok'
        assert _one(awaited, 'execute_result')['content']['data']['text/plain'] == '42'
        background = await qs.jmsg_for('stream', pred=lambda m: parent_id(m) == task_id, queue='iopub', timeout=5)
        assert background['content']['text'] == 'background\n'

        bail = "async def bail(): raise SystemExit('bail')\nres = await asyncio.gather(bail(), return_exceptions=True)\ntype(res[0]).__name__"
        for kw in ({}, dict(subshell_id='sidecar')):
            msgs = await _run(kc, bail, **kw)
            assert _one(msgs, 'execute_reply')['content']['status'] == 'ok'
            assert _one(msgs, 'execute_result')['content']['data']['text/plain'] == "'SystemExit'"

        sleeper = kc.run("print('sleeping', flush=True)\nawait asyncio.sleep(.3)", timeout=5)
        sleeper_msgs = await _until_stream(sleeper, 'sleeping\n')
        complete = await kc.cmd.complete(code='x.rea', cursor_pos=5, timeout=5)
        sleeper_msgs += [m async for m in sleeper]
        assert complete['content']['status'] == 'ok'
        assert _one(sleeper_msgs, 'execute_reply')['content']['status'] == 'ok'

        for marker, code in [('waiting', 'await asyncio.sleep(60)'), ('spinning', 'while True: pass')]:
            running = kc.run(f"print('{marker}', flush=True)\n{code}", timeout=10)
            running_msgs = await _until_stream(running, f'{marker}\n')
            mid = kc.new_msg_id()
            complete = asyncio.ensure_future(kc.shell_request('complete_request', code='x.rea', cursor_pos=5, msg_id=mid, timeout=5))
            await _busy(qs, mid)
            assert (await kc.interrupt(timeout=5))['content']['status'] == 'ok'
            assert (await complete)['content']['status'] == 'ok'
            running_msgs += [m async for m in running]
            interrupted = _one(running_msgs, 'execute_reply')['content']
            assert (interrupted['status'], interrupted['ename']) == ('error', 'KeyboardInterrupt')

        # Completions that wait for the GIL, here held by a regex in C code, leave the control channel responsive.
        holding = kc.run("import re\nprint('holding', flush=True)\nre.match(r'(a+)+$', 'a'*26 + 'b')", timeout=30)
        holding_msgs = await _until_stream(holding, 'holding\n')
        completes = [asyncio.ensure_future(kc.shell_request('complete_request', code='x.rea', cursor_pos=5, timeout=30, subshell_id=sid))
            for sid in (None, 'sidecar')]
        start = time.monotonic()
        await kc.ctl.list_subshell(timeout=5)
        assert time.monotonic() - start < 0.5
        holding_msgs += [m async for m in holding]
        assert _one(holding_msgs, 'execute_reply')['content']['status'] == 'ok'
        assert all(reply['content']['status'] == 'ok' for reply in await asyncio.gather(*completes))

        # Deleting a subshell whose code ignores the interrupt leaves the control channel responsive.
        stubborn = kc.run("import time\nstop = False\nprint('stubborn', flush=True)\nwhile not stop:\n    try: time.sleep(.05)\n"
            "    except KeyboardInterrupt: pass", subshell_id='stubborn', timeout=10)
        stubborn_msgs = await _until_stream(stubborn, 'stubborn\n')
        deleting = asyncio.ensure_future(kc.ctl.delete_subshell(subshell_id='stubborn', timeout=10))
        while 'stubborn' in (await kc.ctl.list_subshell(timeout=5))['content']['subshell_id']: pass
        assert (await kc.reply('stop = True', timeout=5))['content']['status'] == 'ok'
        assert (await deleting)['content']['status'] == 'ok'
        stubborn_msgs += [m async for m in stubborn]
        assert _one(stubborn_msgs, 'execute_reply')['content']['status'] == 'ok'

        # A comm opened outside any execution still reaches clients, with an empty parent header.
        await _run(kc, "import contextvars\nfrom comm import create_comm\n"
            "loop.call_soon(lambda: create_comm(target_name='orphan', data={'n': 1}), context=contextvars.Context())")
        orphan = await qs.jmsg_for('comm_open', pred=lambda m: m['content']['target_name'] == 'orphan', queue='iopub', timeout=5)
        assert orphan['parent_header'] == {} and orphan['content']['data'] == {'n': 1}
        missing_id = kc.new_msg_id()
        missing = await kc.shell_request('execute_request', msg_id=missing_id, timeout=5)
        states = []
        while states[-1:] != ['idle']:
            status = await qs.jmsg_for('status', pred=lambda m: parent_id(m) == missing_id, queue='iopub', timeout=5)
            states.append(status['content']['execution_state'])
        assert missing['content']['status'] == 'error' and missing['content']['ename'] == 'MissingField'
        assert states == ['busy', 'idle']
        missing = await kc.shell_request('complete_request', timeout=5)
        assert missing['content']['status'] == 'error' and missing['content']['matches'] == []
        assert (await kc.ctl.set_env(env=dict(KERNMINI_TEST_ENV='from-ipymini'), timeout=5))['content']['status'] == 'ok'
        assert _one(await _run(kc, "import os; os.environ.get('KERNMINI_TEST_ENV', 'missing')"), 'execute_result')['content']['data']['text/plain'] == "'from-ipymini'"
        assert (await kc.ctl.set_env(env=dict(KERNMINI_TEST_ENV=None), timeout=5))['content']['status'] == 'ok'
        assert _one(await _run(kc, "os.environ.get('KERNMINI_TEST_ENV', 'missing')"), 'execute_result')['content']['data']['text/plain'] == "'missing'"


if __name__ == "__main__":
    from ipymini.shell import make_shell_factory
    from kernmini import run_kernel as serve_kernel

    serve_kernel(sys.argv[-1], make_shell_factory(), loop_factory=asyncio.new_event_loop)
