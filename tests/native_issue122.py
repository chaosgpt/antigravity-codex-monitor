"""Ten simultaneous real SDK clients, one resident and a loopback-only model."""
from contextlib import ExitStack
from http.server import ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from unittest.mock import patch
import uuid

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"plugin"))
import routing
import dispatch_worker
import dsh_automation as auto
import dsh_native
import event_followup


def wait(check, seconds=60):
    end = time.monotonic()+seconds
    while time.monotonic() < end:
        if check():
            return
        time.sleep(.05)
    raise TimeoutError('SDK rendezvous expired')


def client(cli, order):
    folder = auto.root()
    real_popen = subprocess.Popen
    def start(args, **kwargs):
        with (folder/f'host-{order}.log').open('wb') as log:
            kwargs.update(stdout=log, stderr=log)
            proc = real_popen(args, **kwargs)
            (folder/f'launch-{proc.pid}').touch()
            return proc
    dispatch_worker.dsh_command = lambda cwd, env: ['node', cli]
    auto.subprocess.Popen = start
    event_followup.host_state = lambda owner: ('CASCADE_RUN_STATUS_IDLE', folder)
    (folder/f'ready-{order}').touch()
    wait(lambda: (folder/'start').exists())
    request = dict(action='run', request=uuid.uuid4().hex, session='', monitorResume=False,
                   agent='standard', effort='low', cwd=str(folder.parent), sandbox='read-only',
                   permission='read-only', noSubagents=True, prompt='Check local fixture ' + order)
    host = auto.prepare(dict(conversation='chat-' + order, id=uuid.uuid4().hex), request, None)
    turns = list(dsh_native.desktop_rows(dict(request, host=host), timeout=60))
    assert turns[-1].get('ok'), [r.get('message') for r in turns if r.get('type') == 'error']
    if order == '0':
        # Replay after losing an acknowledgement. The exact request must not
        # re-enter the provider, even though the SDK connection is healthy.
        replay = list(dsh_native.desktop_rows(dict(request, host=host), timeout=60))
        assert not replay[-1].get('ok')
    print(host['instance'])


def main(cli):
    from test_issue42_dsh_controls import MockDshMessagesHandler
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory())).resolve()
        env = {k:v for k,v in os.environ.items() if k.upper() in {
            'PATH','PATHEXT','COMSPEC','SYSTEMROOT','WINDIR','TEMP','TMP','TEMPDIR','LANG','SYSTEMDRIVE'}}
        server = stack.enter_context(ThreadingHTTPServer(('127.0.0.1', 0), MockDshMessagesHandler))
        server.requests = []
        server.on_stream = None
        threading.Thread(target=server.serve_forever,daemon=True).start()
        stack.callback(server.shutdown)
        env.update(HOME=str(root), USERPROFILE=str(root), DSH_HOME=str(root/'data'), CODEX_HOME=str(root/'codex'),
                   APPDATA=str(root), LOCALAPPDATA=str(root), PYTHONUTF8='1',
                   DEEPSEEK_BASE_URL=f'http://127.0.0.1:{server.server_port}', DEEPSEEK_API_KEY=uuid.uuid4().hex,
                   NO_PROXY='localhost,127.0.0.1', HTTP_PROXY='http://127.0.0.1:1', HTTPS_PROXY='http://127.0.0.1:1',
                   DO_NOT_TRACK='1', DSH_TELEMETRY='0')
        stack.enter_context(patch.dict(os.environ, env, clear=True))
        with routing.connection(True):
            pass
        with auto.ledger(True):
            pass
        folder = auto.root()
        assert folder.parent.parent == root
        workers = []
        try:
            for i in range(10):
                workers.append(subprocess.Popen([sys.executable, __file__, cli, str(i)],
                                                stdout=subprocess.PIPE, stderr=subprocess.PIPE))
            wait(lambda: len(list(folder.glob('ready-*'))) == 10 or any(w.poll() is not None for w in workers))
            for w in workers:
                if w.poll() is not None:
                    raise RuntimeError(w.communicate()[1].decode('utf-8', errors='replace')[-1000:])
            started = time.monotonic()
            (folder/'start').touch()
            results = [w.communicate(timeout=140) for w in workers]
            errors = [e.decode('utf-8',errors='replace')[-1400:] for w, (_,e) in zip(workers,results) if w.returncode]
            if errors:
                for log in folder.glob('host-*.log'):
                    print(log.read_text(encoding='utf-8',errors='replace')[-1200:])
                raise RuntimeError('\n'.join(dict.fromkeys(errors)))
            assert len(list(folder.glob('launch-*'))) == 1
            calls = [json.dumps(r['messages']) for r in server.requests]
            for i in range(10):
                assert sum(f"Check local fixture {i}" in call for call in calls) == 1, i
            with auto.ledger() as db:
                assert db.execute("SELECT count(*) FROM dispatch_requests").fetchone()[0] == 10
                assert db.execute("SELECT count(*) FROM dispatch_requests WHERE state='accepted'").fetchone()[0] == 10
                assert db.execute("SELECT count(*) FROM sessions").fetchone()[0] == 10
                instance, = db.execute("SELECT instance FROM scheduler_hosts WHERE host='sdk'").fetchone()
            assert {out.decode().strip() for out,_ in results} == {instance}
            assert auto.resident()['instance'] == instance
            print(f'PASS 10 processes, 1 SDK, 10 distinct requests and sessions, replay rejected, warm reuse ({time.monotonic()-started:.2f}s)')
        finally:
            for w in workers:
                if w.poll() is None:
                    w.kill()
                    w.communicate()
            with auto.ledger(True) as db:
                db.execute("INSERT OR REPLACE INTO metadata VALUES('rollback','1')")
            for name in folder.glob('launch-*'):
                pid = int(name.name.split('-')[1])
                wait(lambda: not routing.worker_alive(pid), 20)


if __name__ == '__main__':
    path = str(Path(sys.argv[1]).resolve(strict=True))
    if len(sys.argv) == 2:
        main(path)
    else:
        client(path, sys.argv[2])
