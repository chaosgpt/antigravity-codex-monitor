"""Stop one live recurring DSH turn without cancelling its next occurrence.

Usage: python tests/native_schedule_stop.py path/to/dsh/lib/bin.js sdk|desktop [standard|ptc]
The two roles can run concurrently. Each process owns a temporary profile and a loopback provider.
"""
from contextlib import closing
import json
import os
import secrets
import shutil
import sqlite3
import sys
import threading
import time
from unittest.mock import patch

import native_schedulers as fixture
from native_schedulers import auto, call, routing
import dashboard_server as dashboard
import dispatch_status
import dsh_context
import dsh_native
import event_followup
import followup_hook
import run_models


OWNER = 'chat-a'
DISPATCH = 'schedule-owner'
ORIGINAL = 'Two occurrences scheduled'
SECOND = 'Second occurrence completed'


class HeldReply:
    """Keep the provider request in progress until the test releases it."""
    def __init__(self, text):
        self.text = text
        self.started = threading.Event()
        self.release = threading.Event()

    def __str__(self):
        # MockDshMessagesHandler converts each non-tool reply to text only
        # once its corresponding streaming request has reached the server.
        self.started.set()
        if not self.release.wait(75):
            raise TimeoutError('Scheduled provider reply was never released')
        return self.text


class Provider(fixture.MockDshMessagesHandler):
    def do_POST(self):
        try:
            super().do_POST()
        except ConnectionError:
            # DSH closes the first stream when the native turn is cancelled.
            self.close_connection = True


def until(label, check, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.2)
    raise TimeoutError(label)


def scenario(ready, queues, requests, cwd):
    role = sys.argv[2]
    preset = sys.argv[3] if len(sys.argv) > 3 else 'standard'
    brain = run_models.brain_roots()[0]
    assert brain.is_relative_to(cwd.parent) and auto.root().is_relative_to(cwd.parent)
    artifacts = brain / OWNER
    artifacts.mkdir(parents=True)
    with closing(sqlite3.connect(brain.parent/'conversation_summaries.db')) as chat, chat:
        chat.execute('CREATE TABLE conversation_summaries(conversation_id,status)')
        chat.execute("INSERT INTO conversation_summaries VALUES(?,'CASCADE_RUN_STATUS_IDLE')", (OWNER,))

    # dashboard_server resolves these paths at import time, before main()
    # installs its disposable profile. Do not inspect the developer's home.
    codex = cwd.parent / 'codex'
    first, second = HeldReply('This reply must not be accepted'), HeldReply(SECOND)
    with patch.multiple(dashboard, CODEX_HOME=codex, STATE_DB=codex/'state_missing.sqlite',
                        SESSIONS_DIR=codex/'sessions', DISPATCH_LOG=codex/'codex-worker-dispatches.json'):
        try:
            proc, host = ready(role)
            routing.save_global_defaults(default_executor='dsh')
            routing.choose(OWNER, 'dsh')
            when = int(time.time()) + 20
            start = time.strftime('DTSTART:%Y%m%dT%H%M%SZ', time.gmtime(when))
            plan = dict(title='Two real occurrences', prompt='Check the local fixture', target='this_session',
                        rrule=start+'\nRRULE:FREQ=MINUTELY;INTERVAL=1;COUNT=2')
            queues[role].extend([call('schedule_create', plan, preset), ORIGINAL, first, second])
            submitted = routing.prepare(OWNER, DISPATCH, 'Schedule two checks', str(cwd),
                                        mode='read-only', dsh_agent=preset)
            assert submitted['status'] == 'running', submitted

            def original():
                result = dispatch_status.summary(OWNER, DISPATCH, reconcile=False)
                assert result['status'] in ('running', 'completed'), result
                return result if result['status'] == 'completed' else None

            receipt = until('original dispatch', original, 30)
            sid = receipt['native_session_id']
            assert sid and receipt['final_message'] == ORIGINAL and time.time() < when, receipt
            with auto.ledger() as db:
                task, = db.execute('SELECT id,sid,host FROM plans')
                assert task['sid'] == sid and task['host'] == role, tuple(task)
            with routing.connection(True) as db:
                event_followup.install_schema(db)
                db.execute('INSERT OR IGNORE INTO event_watches(dispatch,owner) VALUES(?,?)', (DISPATCH, OWNER))
                event_followup.stage(db, OWNER, artifacts)
            path = artifacts / followup_hook.receipt_filename(DISPATCH)
            archived = path.read_bytes()
            assert json.loads(archived)['final_message'] == ORIGINAL

            def detail():
                session, = dashboard.session_detail(sid, DISPATCH, 'dsh', OWNER)['sessions']
                turn, = [t for t in session['turns'] if t.get('dispatch_id') == DISPATCH]
                return turn

            def scheduled():
                return [t for t in dsh_context.live(OWNER, sid).get('turns', []) if dsh_context.schedule_only(t)]

            def active_token():
                return detail().get('dsh_schedule_token')

            def wait_active(index, held):
                due = when + 60 * index
                if not held.started.wait(max(0, due - time.time()) + 30):
                    raise TimeoutError(f'Missing real occurrence {index+1}')
                token = until('live schedule token', active_token)
                assert isinstance(token, str)
                assert scheduled()[-1]['status'] == 'running'
                with auto.ledger() as db:
                    run, = db.execute("SELECT * FROM runs WHERE state='running'")
                    assert (run['sid'], run['plan'], run['slot'], run['instance']) == (
                        sid, task['id'], due * 1000, host['instance']), tuple(run)
                return token

            old = wait_active(0, first)
            first_key = dsh_context.live(OWNER, sid)['scheduleControl']['key']
            stopped = dashboard.stop_dispatch(DISPATCH, old, OWNER)
            assert stopped['requested'], stopped
            # Require a native turn/end with an explicit cancellation reason
            # before letting the fake provider respond. A failed DB row alone
            # or a dropped socket is insufficient evidence of interruption.
            def cancelled():
                turns = scheduled()
                return turns and turns[0].get('end') and turns[0]['status'] in ('cancelled', 'aborted')
            until('native first-turn cancellation', cancelled)
            assert not active_token()
            first.release.set()
            print('PASS', role, preset, 'first scheduled turn cancelled; waiting for recurrence', flush=True)

            current = wait_active(1, second)
            assert old != current
            try:
                dashboard.stop_dispatch(DISPATCH, old, OWNER)
            except ValueError:
                pass
            else:
                raise AssertionError('Previous occurrence token was accepted on the next turn')
            # A request can also become stale between Monitor's check and
            # delivery to the host. Exercise that second guard independently.
            stale = dict(action='stopScheduleTurn', host=host, owner=OWNER, sid=sid,
                         instance=host['instance'], key=first_key)
            rows = list(dsh_native.desktop_rows(stale, timeout=5))
            assert rows[-1] == {'type': 'closed', 'ok': False}
            assert any(r.get('type') == 'error' and 'Scheduled turn changed' in r['message'] for r in rows)
            print('PASS', role, preset, 'host independently rejected stale request', flush=True)
            assert scheduled()[-1]['status'] == 'running'
            second.release.set()

            def finished():
                turns = scheduled()
                return len(turns) == 2 and turns[-1]['status'] == 'completed' and turns[-1].get('end')
            until('second occurrence completion', finished)
            a, b = scheduled()
            assert a['status'] in ('cancelled', 'aborted') and a['end'] < b['seq'] and b['reply'] == SECOND, (a, b)
            assert not active_token() and proc.poll() is None
            with auto.ledger() as db:
                runs = db.execute('SELECT * FROM runs ORDER BY slot').fetchall()
                assert len(runs) == 2 and all(r['ended'] for r in runs), [tuple(r) for r in runs]
                assert [r['state'] for r in runs] == ['aborted', 'completed']
                assert db.execute('SELECT count(*) FROM plans').fetchone()[0] == 1
                assert db.execute('SELECT count(*) FROM sessions').fetchone()[0] == 1
                assert db.execute('SELECT count(*) FROM dispatch_requests').fetchone()[0] == 1
            with routing.connection() as db:
                job, = db.execute('SELECT * FROM jobs')
                assert job['id'] == DISPATCH and job['status'] == 'completed' and not job['cancel_requested']
                assert db.execute('SELECT count(*) FROM event_outbox').fetchone()[0] == 1
            latest = original()
            for key in ('dispatch_id', 'attempt_id', 'native_session_id', 'status', 'final_message'):
                assert latest[key] == receipt[key], key
            assert path.read_bytes() == archived
            assert len(requests[role]) == 4 and not queues[role], len(requests[role])
            print('PASS', role, preset, 'stale token rejected, second turn completed, original receipt unchanged')
        finally:
            first.release.set()
            second.release.set()


if __name__ == '__main__':
    if len(sys.argv) not in (3, 4) or sys.argv[2] not in ('sdk', 'desktop') or (
            len(sys.argv) == 4 and sys.argv[3] not in ('standard', 'ptc')):
        raise SystemExit(__doc__)
    cli = os.environ.get('ANTIGRAVITY_MONITOR_DSH_PATH') or shutil.which('dsh')
    if not cli:
        raise SystemExit('Set ANTIGRAVITY_MONITOR_DSH_PATH to the isolated dsh CLI')
    with patch.object(fixture, 'MockDshMessagesHandler', Provider), patch.dict(
            os.environ, ANTIGRAVITY_MONITOR_DSH_PATH=cli, ANTIGRAVITY_MONITOR_DSH_STORED_AUTH='0',
            DSH_TELEMETRY='0', DO_NOT_TRACK='1', NO_PROXY='localhost,127.0.0.1',
            HTTP_PROXY='http://127.0.0.1:1', HTTPS_PROXY='http://127.0.0.1:1',
            DEEPSEEK_API_KEY=secrets.token_hex(16), DEEPSEEK_BASE_URL='http://127.0.0.1:1'):
        fixture.main(scenario)
