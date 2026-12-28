"""omp rpc-ui transport, three-executor routing/UI state and the independent OMP migration.

Everything here runs against the fake peer in `fixtures/omp_rpc_peer.py`; no real
omp binary or paid model request is ever involved.
"""
from contextlib import ExitStack, closing
import concurrent.futures
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import MagicMock, patch

TESTS = Path(__file__).resolve().parent
PLUGIN = TESTS.parent / "plugin"
for folder in (str(TESTS), str(PLUGIN)):
    if folder not in sys.path:
        sys.path.insert(0, folder)

import dashboard_server
import dispatch_log
import dispatch_status
import dispatch_worker as worker
import executables
import model_catalog
import omp_rpc_server
import routing
import server
import updates

import test_continue_dispatch as continuation

FIXTURES = TESTS / "fixtures"
PEER = FIXTURES / "omp_rpc_peer.py"
# Same interpreter, but the module under test only sees this string.
OMP_CLI = "/fake/omp-rpc-ui"
SESSION = "0b7c2f1e-6a4d-4c8e-9f10-2d3a4b5c6d7e"


def jsonl(path):
    try:
        text = Path(path).read_text(encoding="utf-8")
    except OSError:
        return []
    return [json.loads(line) for line in text.splitlines() if line.strip()]


def response_for(path, rpc_id):
    return next((frame for frame in jsonl(path) if frame.get("id") == rpc_id), None)


class TempHome(unittest.TestCase):
    """A private CODEX_HOME/DSH_HOME so no real install or database leaks in."""

    def setUp(self):
        stack = ExitStack()
        self.addCleanup(stack.close)
        folder = stack.enter_context(tempfile.TemporaryDirectory())
        self.root = Path(folder).resolve()
        self.cwd = self.root / "workspace"
        self.cwd.mkdir()
        stack.enter_context(patch.dict(os.environ, {
            "CODEX_HOME": str(self.root / "codex"), "DSH_HOME": str(self.root / "dsh"),
            "PI_CODING_AGENT_DIR": str(self.root / "omp-agent"),
            "ANTIGRAVITY_SCRATCH_DIR": str(self.root / "scratch")}))
        stack.enter_context(patch.object(Path, "home", return_value=self.root))
        stack.enter_context(patch.multiple(
            dashboard_server, CODEX_HOME=self.root / "codex", STATE_DB=self.root / "state.sqlite",
            SESSIONS_DIR=self.root / "sessions", DISPATCH_LOG=self.root / "dispatches.json"))
        self.stack = stack

    def patch(self, target, attribute, **kwargs):
        return self.stack.enter_context(patch.object(target, attribute, **kwargs))


# ---------------------------------------------------------------------------
# 1. Executable discovery
# ---------------------------------------------------------------------------


class OmpExecutableTests(TempHome):
    def setUp(self):
        super().setUp()
        self.stack.enter_context(patch.dict(os.environ, {"PATH": ""}))
        executables.registered_dirs.cache_clear()
        self.addCleanup(executables.registered_dirs.cache_clear)
        executables.refresh()
        self.addCleanup(executables.refresh)

    def make_cli(self, relative):
        path = self.root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()
        path.chmod(0o755)
        return path

    def test_executor_names_include_omp(self):
        self.assertIn("omp", executables.EXECUTOR_NAMES)
        self.assertEqual(tuple(executables.EXECUTOR_NAMES), ("codex", "dsh", "omp"))

    def test_override_finds_fake_binary_and_probe_reads_its_version(self):
        cli = self.make_cli("tools/omp")
        result = subprocess.CompletedProcess([str(cli), "--version"], 0, b"omp/19.4.11\n", b"")
        with patch.dict(os.environ, {"ANTIGRAVITY_MONITOR_OMP_PATH": str(cli)}), \
                patch.object(executables.subprocess, "run", return_value=result) as run:
            self.assertEqual(executables.executable("omp"), str(cli))
            probe = executables.probe("omp")
            self.assertEqual((probe["available"], probe["path"], probe["version"]), (True, str(cli), "omp/19.4.11"))
            self.assertEqual(run.call_args.args[0], [str(cli), "--version"])

    def test_override_rejects_missing_non_executable_and_wrong_suffix(self):
        missing = self.root / "nowhere/omp"
        with patch.dict(os.environ, {"ANTIGRAVITY_MONITOR_OMP_PATH": str(missing)}):
            self.assertIsNone(executables.executable("omp"))
            self.assertFalse(executables.probe("omp")["available"])
        # A Windows-style override must carry one of the executable suffixes.
        wrong = self.make_cli("tools/omp.txt")
        with patch.dict(os.environ, {"ANTIGRAVITY_MONITOR_OMP_PATH": str(wrong)}), \
                patch.object(sys, "platform", "win32"):
            self.assertIsNone(executables.executable("omp"))
        right = self.make_cli("tools/omp.exe")
        with patch.dict(os.environ, {"ANTIGRAVITY_MONITOR_OMP_PATH": str(right)}), \
                patch.object(sys, "platform", "win32"):
            self.assertEqual(executables.executable("omp"), str(right))
        if os.name != "nt":
            # POSIX also requires the execute bit.
            plain = self.make_cli("tools/omp-plain")
            plain.chmod(0o644)
            with patch.dict(os.environ, {"ANTIGRAVITY_MONITOR_OMP_PATH": str(plain)}):
                self.assertIsNone(executables.executable("omp"))

    def test_probe_report_has_one_key_per_executor(self):
        env = {"PATH": "", "HOME": str(self.root),
               "ANTIGRAVITY_MONITOR_CODEX_PATH": str(self.root / "no-codex"),
               "ANTIGRAVITY_MONITOR_DSH_PATH": str(self.root / "no-dsh"),
               "ANTIGRAVITY_MONITOR_OMP_PATH": str(self.root / "no-omp")}
        result = subprocess.run([sys.executable, str(PLUGIN / "executables.py")],
                                capture_output=True, env=dict(os.environ, **env), timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr.decode("utf-8", "replace"))
        report = json.loads(result.stdout)
        self.assertEqual(set(report), {"codex", "dsh", "omp"})
        self.assertFalse(any(entry["available"] for entry in report.values()))


# ---------------------------------------------------------------------------
# 2. Model catalog
# ---------------------------------------------------------------------------


class OmpModelCatalogTests(TempHome):
    def setUp(self):
        super().setUp()
        self.project = self.root / "project"
        self.project.mkdir()
        self.agent = self.root / "omp-agent"
        self.agent.mkdir()
        (self.agent / "config.yml").write_text("model: vendor/default\n", encoding="utf-8")
        (self.agent / "models.yml").write_text("[]\n", encoding="utf-8")
        (self.project / ".omp").mkdir()
        (self.project / ".omp/config.yml").write_text("project: true\n", encoding="utf-8")
        self.cli = self.root / "omp"
        self.cli.write_text("#!/bin/sh\n", encoding="utf-8")
        self.cli.chmod(0o755)
        model_catalog._omp_cache.clear()
        self.addCleanup(model_catalog._omp_cache.clear)
        self.calls = []

    def fake_run(self, args, **kwargs):
        self.calls.append(list(args))
        self.assertEqual(args[0], str(self.cli))
        if args[1:] == ["models", "--json"]:
            payload = {"models": [
                {"selector": "vendor/model-a", "name": "Model A", "thinking": ["low", "high"],
                 "provider": "vendor"},
                {"selector": "vendor/model-b", "name": "Model B", "thinking": ["medium"]},
                {"selector": "vendor/model-a", "name": "Duplicate"},
                {"selector": "-bad", "name": "Rejected"},
                "not-a-dict"]}
            stdout = json.dumps(payload).encode()
        elif args[1:] == ["config", "get", "modelRoles", "--json"]:
            stdout = json.dumps({"value": {"default": "vendor/model-a:high"}}).encode()
        else:  # pragma: no cover - the transport never asks for anything else
            raise AssertionError(args)
        return subprocess.CompletedProcess(args, 0, stdout, b"")

    def models(self):
        with patch.object(model_catalog.executables, "executable", return_value=str(self.cli)), \
                patch.object(subprocess, "run", side_effect=self.fake_run):
            return model_catalog.omp_models("chat", str(self.project))

    def test_catalog_maps_selector_name_thinking_and_configured_default(self):
        self.assertEqual(self.models(), [
            {"model": "vendor/model-a", "displayName": "Model A", "efforts": ["low", "high"],
             "provider": "vendor", "configured": True},
            {"model": "vendor/model-b", "displayName": "Model B", "efforts": ["medium"]},
        ])
        self.assertEqual(self.calls, [[str(self.cli), "models", "--json"],
                                      [str(self.cli), "config", "get", "modelRoles", "--json"]])

    def test_config_signature_invalidates_the_cached_catalog(self):
        self.models()
        self.assertEqual(len(self.calls), 2)
        self.models()
        self.assertEqual(len(self.calls), 2, "a warm catalog must not spawn omp again")
        (self.project / ".omp/config.yml").write_text("project: changed\n", encoding="utf-8")
        self.models()
        self.assertEqual(len(self.calls), 4)

    def test_missing_cli_is_a_plain_error(self):
        with patch.object(model_catalog.executables, "executable", return_value=None), \
                patch.object(subprocess, "run", side_effect=AssertionError("must not run")):
            with self.assertRaisesRegex(ValueError, "OMP"):
                model_catalog.omp_models("chat", str(self.project))


# ---------------------------------------------------------------------------
# 4a / 8a. Overlay text and launch flags (platform independent)
# ---------------------------------------------------------------------------


class OmpOverlayTests(unittest.TestCase):
    def test_read_only_overlay_denies_every_write_and_execute_path(self):
        text = omp_rpc_server.overlay_text("read-only", True)
        for token in ("always-ask", "bash: prompt", "edit: deny", "write: deny",
                      "ast_edit: deny", "eval: deny", "debug: deny",
                      "allowCompoundCommands: false", "maxRecursionDepth: 0"):
            self.assertIn(token, text)
        # The read-only bash allowlist is what keeps common read-only commands prompt-free.
        for pattern in ('- match: "git status*"', '- match: "ls*"', '- match: "rg*"'):
            self.assertIn(pattern, text)
        self.assertIsNone(omp_rpc_server.overlay_text("write", True))

    def test_subagent_overlay_only_disables_recursion(self):
        text = omp_rpc_server.overlay_text("write", False)
        body = [line for line in text.splitlines() if line and not line.startswith("#")]
        self.assertEqual(body, ["task:", "  maxRecursionDepth: 0"])

    def job(self, mode="read-only", **fields):
        return dict({"cwd": "/project", "mode": mode, "resume": "", "effort": "high"}, **fields)

    def test_launch_command_flag_list(self):
        base = [OMP_CLI, "--mode", "rpc-ui", "--cwd", "/project", "--no-pty", "--no-title"]
        self.assertEqual(
            omp_rpc_server.launch_command(OMP_CLI, self.job(omp_model="vendor/model-a", omp_effort="xhigh"),
                                          "/tmp/overlay.yml", "session-1"),
            [*base, "--model", "vendor/model-a", "--thinking", "xhigh", "--config", "/tmp/overlay.yml",
             "--resume", "session-1"])
        self.assertEqual(omp_rpc_server.launch_command(OMP_CLI, self.job(), None, ""), base)
        with patch.dict(os.environ, {"ANTIGRAVITY_MONITOR_WRITE_SANDBOX": "full-access"}):
            self.assertEqual(omp_rpc_server.launch_command(OMP_CLI, self.job("write"), None, ""),
                             [*base, "--approval-mode", "yolo"])
        with patch.dict(os.environ, {"ANTIGRAVITY_MONITOR_WRITE_SANDBOX": "workspace-write"}):
            self.assertEqual(omp_rpc_server.launch_command(OMP_CLI, self.job("write"), None, ""), base)

    def test_resume_argument_prefers_the_recorded_session_file(self):
        with tempfile.TemporaryDirectory() as folder:
            transcript = Path(folder) / "session.jsonl"
            self.assertEqual(omp_rpc_server.resume_argument({"resume": "session-1"}, str(transcript)), "session-1")
            transcript.write_text("{}\n", encoding="utf-8")
            self.assertEqual(omp_rpc_server.resume_argument({"resume": "session-1"}, str(transcript)),
                             str(transcript))
        self.assertEqual(omp_rpc_server.resume_argument({"resume": ""}, ""), "")


# ---------------------------------------------------------------------------
# 3, 4b, 5, 6, 7, 8b. End-to-end transport against the fake peer
# ---------------------------------------------------------------------------


class OmpDispatchTests(unittest.TestCase):
    setUp = continuation.ContinueTests.setUp
    parent = continuation.ContinueTests.parent
    job = continuation.ContinueTests.job

    # -- harness -----------------------------------------------------------

    def next_cwd(self):
        index = getattr(self, "_runs", 0)
        self._runs = index + 1
        path = self.root / f"run-{index}"
        path.mkdir(parents=True, exist_ok=True)
        return path

    def spawn(self, case, *, mode="read-only", resume="", allow_subagents=1,
              omp_model=None, omp_effort=None, cwd=None, native_rollout=None, job_id="test"):
        self.parent(job_id, "omp", resume, "running", resume=resume)
        cwd = Path(cwd) if cwd else self.next_cwd()
        cwd.mkdir(parents=True, exist_ok=True)
        with routing.connection(True) as db:
            db.execute("""UPDATE jobs SET cwd=?,attempt_id='attempt',prompt=?,mode=?,resume=?,
                native_rollout_path=? WHERE id=?""",
                (str(cwd), case, mode, resume, native_rollout, job_id))
        job = dict(self.job(job_id))
        job.update(omp_model=omp_model, omp_effort=omp_effort, omp_allow_subagents=allow_subagents)
        trace = {"workdir": str(cwd), "events": worker.EventJournal(), "worker": os.getpid()}
        return job, trace, cwd

    def run_turn(self, job, trace):
        diagnostics = tempfile.TemporaryFile()
        try:
            native_popen = subprocess.Popen

            def launch(args, **kwargs):
                if args and args[0] == OMP_CLI:
                    args = [sys.executable, str(PEER), *args[1:]]
                return native_popen(args, **kwargs)

            with patch.object(routing, "executable", return_value=OMP_CLI), \
                    patch.object(subprocess, "Popen", launch):
                status = omp_rpc_server.run(job, trace, diagnostics, worker)
            worker.save(job, trace, status)
            return status
        finally:
            diagnostics.close()

    def run_peer(self, job, trace, driver=None, timeout=20):
        with concurrent.futures.ThreadPoolExecutor(1) as pool:
            task = pool.submit(self.run_turn, job, trace)
            try:
                deadline = time.monotonic() + timeout
                while not task.done() and time.monotonic() < deadline:
                    if driver:
                        driver()
                    time.sleep(.02)
                self.assertTrue(task.done(), f"peer timed out: {self.questions()}")
                return task.result()
            finally:
                if not task.done():
                    with routing.connection(True) as db:
                        db.execute("UPDATE jobs SET cancel_requested=1 WHERE id='test'")
                    task.result(timeout=10)

    # -- polling -----------------------------------------------------------

    def questions(self):
        with routing.connection() as db:
            return [dict(q) for q in db.execute("SELECT * FROM questions ORDER BY created_ms,rowid")]

    def replies(self):
        with routing.connection() as db:
            return {r["reply_id"]: dict(r) for r in db.execute("SELECT * FROM question_replies")}

    def wait(self, predicate, message, timeout=10):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(.02)
        self.fail(f"timed out waiting for {message}: questions={self.questions()}")

    def submit(self, question, reply_id, answers):
        receipt = routing.submit_question_reply("chat", "test", question["question_id"], reply_id, answers,
                                                attempt_id="attempt")
        self.assertEqual(receipt["delivery_state"], "accepted")

    def prompt_sent(self):
        row = self.job("test")
        return bool(json.loads(row["trace"] or "{}").get("sending_prompt"))

    def steer(self, steer_id):
        with routing.connection() as db:
            row = db.execute("SELECT * FROM dispatch_steers WHERE steer_id=?", (steer_id,)).fetchone()
        return dict(row) if row else None

    def shell_question(self, row):
        return json.loads(row["payload_json"])["questions"][0]

    # -- 3. round trip -----------------------------------------------------

    def test_round_trip_projects_events_stats_and_session(self):
        job, trace, cwd = self.spawn("roundtrip")
        status = self.run_turn(job, trace)
        self.assertEqual(status, "completed")
        saved = self.job("test")
        self.assertEqual(saved["transport_kind"], "omp_rpc_ui")
        self.assertEqual(saved["native_session_id"], SESSION)
        self.assertEqual(saved["native_rollout_path"], str((cwd / "omp-session.jsonl").resolve()))
        self.assertEqual(saved["status"], "completed")

        # The launch flags the peer actually received.
        launch, = jsonl(cwd / "omp-argv.jsonl")
        self.assertEqual(launch["argv"][:6], ["--mode", "rpc-ui", "--cwd", str(cwd), "--no-pty", "--no-title"])
        self.assertEqual(launch["flags"]["--cwd"], str(cwd))
        self.assertNotIn("--approval-mode", launch["flags"])
        # A read-only attempt always carries the read-only overlay.
        self.assertEqual(Path(launch["flags"]["--config"]).name, "monitor-overlay.yml")
        self.assertEqual((cwd / "omp-overlay.yml").read_text(encoding="utf-8"),
                         omp_rpc_server.overlay_text("read-only", True))

        with routing.connection() as db:
            stored = routing.job_trace(db, saved)
            events = stored["events"]
            files = stored["files"]
        self.assertEqual(stored["tokens"], {"scope": "session", "input": 10, "cached": 3,
                                           "output": 5, "reasoning": 1, "total": 18})
        self.assertEqual(stored["cost"], 0.0123)
        commands = [event for event in events if event["kind"] == "command"]
        self.assertEqual([event["call_id"] for event in commands], ["call-1", "call-2", "call-3"])
        bash, edit, live = commands
        self.assertEqual((bash["tool"], bash["cmd"], bash["is_shell"]), ("bash", "printf hi", True))
        self.assertEqual((bash["phase"], bash["exit_code"], bash["output"]),
                         ("returned", 7, "hi\n[exit code: 7]"))
        self.assertIsInstance(bash["duration_s"], float)
        self.assertEqual((edit["cmd"], edit["is_shell"]), ("edit x.txt", False))
        self.assertEqual((live["cmd"], live["output"], live["phase"]), ("npm test", "live output", "waiting"))
        self.assertEqual([event["text"] for event in events if event["kind"] == "commentary"], ["Working on it"])
        self.assertEqual([event["text"] for event in events if event["kind"] == "final_message"], ["All done."])
        change, = [event for event in events if event["kind"] == "file_change"]
        self.assertEqual(change["changes"][0]["path"], "x.txt")
        self.assertEqual(change["changes"][0]["kind"], "update")
        self.assertEqual(change["changes"][0]["diff"], omp_rpc_server.dsh_file_changes.diff_text("old", "new"))
        self.assertEqual(files, [{"path": "x.txt", "kind": "update"}])

        self.assertEqual(trace["final_message"], "All done.")
        self.assertEqual(trace["tokens"], {"scope": "session", "input": 10, "cached": 3,
                                           "output": 5, "reasoning": 1, "total": 18})
        self.assertEqual(trace["cost"], 0.0123)
        self.assertEqual((trace["model"], trace["model_display"], trace["effort"]),
                         ("vendor/model-a", "Model A", "high"))

        summary = dispatch_status.summary("chat", "test")
        self.assertEqual((summary["status"], summary["executor"], summary["model"]),
                         ("completed", "omp", "vendor/model-a"))
        self.assertEqual(summary["final_message"], "All done.")
        self.assertEqual(summary["native_session_id"], SESSION)
        self.assertEqual(summary["workdir"], str(cwd))

    # -- 4b. read-only overlay and controlled bash approval -----------------

    def test_read_only_overlay_and_controlled_bash_approval(self):
        job, trace, cwd = self.spawn("approval", mode="read-only")
        answered = set()

        def drive():
            for row in self.questions():
                if row["state"] != "open" or row["rpc_id"] in answered:
                    continue
                decision = "允许本次操作" if row["rpc_id"] == "approve-accept" else "拒绝本次操作"
                self.submit(row, "approval-" + row["rpc_id"], {"decision": decision})
                answered.add(row["rpc_id"])

        self.assertEqual(self.run_peer(job, trace, drive), "completed")

        launch, = jsonl(cwd / "omp-argv.jsonl")
        self.assertNotIn("--approval-mode", launch["flags"])
        overlay = cwd / "omp-overlay.yml"
        self.assertEqual(overlay.read_text(encoding="utf-8"),
                         omp_rpc_server.overlay_text("read-only", True))

        rows = {row["rpc_id"]: row for row in self.questions()}
        self.assertEqual(set(rows), {"approve-accept", "approve-decline"})
        for rpc_id, command in (("approve-accept", "touch build/out"), ("approve-decline", "rm -rf build")):
            row = rows[rpc_id]
            self.assertEqual((row["kind"], row["source"], row["reply_route"], row["state"]),
                             ("approval", "codex_approval", "live_rpc", "delivered"))
            self.assertEqual(row["is_blocking"], 1)
            question = self.shell_question(row)
            self.assertIn(command, question["question"])
            self.assertEqual([option["label"] for option in question["options"]],
                             ["允许本次操作", "拒绝本次操作"])
            self.assertIn("原因：read-only boundary", question["question"])
        self.assertEqual({reply["state"] for reply in self.replies().values()}, {"delivered"})
        self.assertEqual(response_for(cwd / "omp-ui-responses.jsonl", "approve-accept"),
                         {"type": "extension_ui_response", "id": "approve-accept", "confirmed": True})
        self.assertEqual(response_for(cwd / "omp-ui-responses.jsonl", "approve-decline"),
                         {"type": "extension_ui_response", "id": "approve-decline", "confirmed": False})

    def test_write_overlay_is_only_the_subagent_boundary(self):
        for allow, expected_config in ((0, omp_rpc_server.overlay_text("write", False)), (1, None)):
            with self.subTest(allow_subagents=allow), \
                    patch.dict(os.environ, {"ANTIGRAVITY_MONITOR_WRITE_SANDBOX": "full-access"}):
                job, trace, cwd = self.spawn("write-quiet", mode="write", allow_subagents=allow,
                                             job_id=f"write-{allow}")
                self.assertEqual(self.run_turn(job, trace), "completed")
                launch, = jsonl(cwd / "omp-argv.jsonl")
                self.assertEqual(launch["flags"].get("--approval-mode"), "yolo")
                if expected_config is None:
                    self.assertNotIn("--config", launch["flags"])
                    self.assertFalse((cwd / "omp-overlay.yml").exists())
                else:
                    self.assertEqual(Path(launch["flags"]["--config"]).name, "monitor-overlay.yml")
                    self.assertEqual((cwd / "omp-overlay.yml").read_text(encoding="utf-8"), expected_config)

    # -- 5. extension_ui_request / response questioning --------------------

    def test_extension_ui_questions_and_cancel(self):
        job, trace, cwd = self.spawn("questions")
        answered = set()
        opened = set()

        def drive():
            for row in self.questions():
                rpc_id = row["rpc_id"]
                if row["state"] != "open" or rpc_id in answered:
                    continue
                opened.add(rpc_id)
                self.assertEqual(row["state"], "open")
                if rpc_id == "ui-select":
                    self.submit(row, "r-select", {"value": ["A"]})
                elif rpc_id == "ui-input":
                    self.submit(row, "r-input", {"value": ["alice"]})
                elif rpc_id == "ui-ask":
                    self.submit(row, "r-ask", {"q1": ["A"], "q2": ["Y", "extra"]})
                elif rpc_id == "ui-form":
                    self.submit(row, "r-form", {"size": ["m"], "opts": ["x", "y"], "note": ["hello"]})
                elif rpc_id == "gone":
                    (cwd / "omp-cancel-trigger").touch()
                answered.add(rpc_id)

        self.assertEqual(self.run_peer(job, trace, drive), "completed")
        self.assertEqual(opened, {"ui-select", "ui-input", "ui-ask", "ui-form", "gone"})

        rows = {row["rpc_id"]: row for row in self.questions()}
        self.assertEqual(set(rows), {"ui-select", "ui-input", "ui-ask", "ui-form", "gone"})
        for rpc_id in ("ui-select", "ui-input", "ui-ask", "ui-form"):
            row = rows[rpc_id]
            self.assertEqual((row["kind"], row["source"], row["reply_route"], row["is_blocking"]),
                             ("user_input", "codex_rpc", "live_rpc", 1))
        self.assertEqual({rows[rpc_id]["state"] for rpc_id in
                          ("ui-select", "ui-input", "ui-ask", "ui-form")}, {"delivered"})
        self.assertEqual(rows["gone"]["state"], "closed")

        select = self.shell_question(rows["ui-select"])
        self.assertEqual(select["id"], "value")
        self.assertEqual([option["label"] for option in select["options"]], ["A", "B"])
        self.assertEqual(select["options"][0]["description"], "First")
        self.assertEqual(select["recommended"], "B")
        ask = json.loads(rows["ui-ask"]["payload_json"])["questions"]
        self.assertEqual([question["id"] for question in ask], ["q1", "q2"])
        self.assertEqual([option["label"] for option in ask[0]["options"]], ["A", "B"])
        self.assertTrue(ask[1].get("multiSelect"))
        form = json.loads(rows["ui-form"]["payload_json"])["questions"]
        self.assertEqual([question["id"] for question in form], ["size", "opts", "note"])
        self.assertTrue(form[1].get("multiSelect"))
        self.assertTrue(form[2]["allow_free_text"])
        self.assertEqual([option["label"] for option in form[0]["options"]], ["s", "m"])

        responses = cwd / "omp-ui-responses.jsonl"
        self.assertEqual(response_for(responses, "ui-select"),
                         {"type": "extension_ui_response", "id": "ui-select", "value": "A"})
        self.assertEqual(response_for(responses, "ui-input"),
                         {"type": "extension_ui_response", "id": "ui-input", "value": "alice"})
        self.assertEqual(response_for(responses, "ui-ask")["answers"], [
            {"id": "q1", "selectedOptions": ["A"]},
            {"id": "q2", "selectedOptions": ["Y"], "customInput": "extra"}])
        self.assertEqual(response_for(responses, "ui-form")["data"],
                         {"size": "m", "opts": ["x", "y"], "note": "hello"})
        answered_ids = {frame.get("id") for frame in jsonl(responses)}
        self.assertFalse(answered_ids & {"gone", "cancel-gone", "ntf", "widget"})
        # `notify` and `setWidget` never became questions either.
        self.assertFalse({"ntf", "widget"} & set(rows))

    # -- 6. steer / follow_up and the post-turn fallback -------------------

    def test_steer_and_follow_up_are_delivered(self):
        job, trace, cwd = self.spawn("steer")
        submitted = set()

        def drive():
            if "steer" not in submitted and self.prompt_sent():
                routing.submit_steer("chat", "test", "s-steer", "focus on the failing test",
                                     delivery_mode="steer", fallback="continue")
                submitted.add("steer")
            if "steer" in submitted and "followup" not in submitted and self.steer("s-steer")["state"] == "delivered":
                routing.submit_steer("chat", "test", "s-follow", "then summarize",
                                     delivery_mode="followup", fallback="continue")
                submitted.add("followup")

        self.assertEqual(self.run_peer(job, trace, drive), "completed")
        self.assertEqual((self.steer("s-steer")["state"], self.steer("s-follow")["state"]),
                         ("delivered", "delivered"))
        frames = [frame for frame in jsonl(cwd / "omp-commands.jsonl")
                  if frame.get("type") in ("steer", "follow_up")]
        self.assertEqual([(frame["type"], frame["message"]) for frame in frames],
                         [("steer", "focus on the failing test"), ("follow_up", "then summarize")])

    def late_steer(self, fallback, expected_state):
        job, trace, cwd = self.spawn(f"late-steer-{fallback}")
        submitted = set()

        def drive():
            if "sent" not in submitted and self.prompt_sent():
                routing.submit_steer("chat", "test", "s-late", "continue after the yield",
                                     delivery_mode="steer", fallback=fallback)
                submitted.add("sent")

        self.assertEqual(self.run_peer(job, trace, drive), "completed")
        steer = self.steer("s-late")
        self.assertEqual((steer["state"], bool(steer["child_dispatch_id"])),
                         (expected_state, fallback == "continue"))
        if fallback == "continue":
            child = self.job(steer["child_dispatch_id"])
            self.assertEqual((child["parent_dispatch_id"], child["prompt"], child["executor"]),
                             ("test", "continue after the yield", "omp"))
            self.assertEqual(self.launches, [steer["child_dispatch_id"]])
        else:
            self.assertTrue(steer["error_message"])
            self.assertEqual(self.launches, [])

    def test_steer_after_turn_with_continue_starts_a_child(self):
        self.late_steer("continue", "continued")

    def test_steer_after_turn_with_fail_is_recorded(self):
        self.late_steer("fail", "failed")

    # -- 7. abort cancellation --------------------------------------------

    def test_cancel_aborts_answers_pending_ui_and_leaves_no_process(self):
        job, trace, cwd = self.spawn("cancel")
        cancelled = set()

        def drive():
            if "cancel" not in cancelled and any(
                    row["rpc_id"] == "cancel-me" and row["state"] == "open" for row in self.questions()):
                with routing.connection(True) as db:
                    db.execute("UPDATE jobs SET cancel_requested=1 WHERE id='test'")
                cancelled.add("cancel")

        self.assertEqual(self.run_peer(job, trace, drive), "aborted")
        self.assertEqual(self.job("test")["status"], "aborted")
        abort, = jsonl(cwd / "omp-abort.json")
        self.assertEqual(abort["type"], "abort")
        self.assertEqual(response_for(cwd / "omp-ui-responses.jsonl", "cancel-me"),
                         {"type": "extension_ui_response", "id": "cancel-me", "cancelled": True})
        question, = self.questions()
        self.assertEqual((question["rpc_id"], question["state"]), ("cancel-me", "closed"))
        pids = jsonl(cwd / "omp-peer-pids.json")[-1]
        self.assertEqual(pids["peer"], jsonl(cwd / "omp-peer-pids.json")[0]["peer"])
        self.assertIsNotNone(pids["child"])
        for pid in (pids["peer"], pids["child"]):
            self.wait(lambda pid=pid: not dispatch_log.worker_alive(pid), f"process {pid} to exit", timeout=10)

    # -- 8b. resume across a moved worktree --------------------------------

    def resume(self, *, transcript):
        cwd = self.next_cwd()
        job, trace, _ = self.spawn("resume-quiet", resume=SESSION, cwd=cwd, native_rollout=str(transcript))
        self.assertEqual(self.run_turn(job, trace), "completed")
        launch, = jsonl(cwd / "omp-argv.jsonl")
        return cwd, launch

    def test_resume_prefers_the_recorded_session_file_outside_the_worktree(self):
        # The continuation runs in a fresh worktree directory while the transcript
        # stays in the native session store, so only the recorded path can resume it.
        sessions = self.root / "elsewhere" / "sessions"
        sessions.mkdir(parents=True)
        transcript = sessions / f"{SESSION}.jsonl"
        transcript.write_text(json.dumps({"type": "session", "sessionId": SESSION}) + "\n", encoding="utf-8")
        cwd, launch = self.resume(transcript=transcript)
        self.assertFalse(transcript.is_relative_to(cwd), "the transcript must live outside the worktree")
        self.assertEqual(launch["flags"]["--resume"], str(transcript.resolve()))
        self.assertEqual(launch["flags"]["--cwd"], str(cwd))
        self.assertEqual(self.job("test")["native_session_id"], SESSION)

    def test_resume_falls_back_to_the_session_id_when_the_file_is_gone(self):
        missing = self.root / "elsewhere" / "deleted.jsonl"
        cwd, launch = self.resume(transcript=missing)
        self.assertEqual(launch["flags"]["--resume"], SESSION)
        self.assertEqual(self.job("test")["native_session_id"], SESSION)
        self.assertEqual(self.job("test")["native_rollout_path"],
                         str((cwd / "omp-session.jsonl").resolve()))


# ---------------------------------------------------------------------------
# 9. OMP migration and trigger protection
# ---------------------------------------------------------------------------


class OmpMigrationTests(TempHome):
    def setUp(self):
        super().setUp()
        path = routing.database()
        path.parent.mkdir()
        with closing(sqlite3.connect(path)) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("BEGIN IMMEDIATE")
            routing._ensure_upstream_schema(db)
            for statement in (
                    """INSERT INTO jobs (id,conversation,prompt,cwd,mode,effort,resume,executor,status,
                         created,started,updated,trace) VALUES
                         ('legacy','chat','old task','','read-only','high','','codex','completed',1,1,2,'{}')""",
                    """INSERT INTO conversation_settings (conversation,policy,model,effort,speed)
                         VALUES ('chat','allow_override','local/codex','high','fast')""",
                    """INSERT INTO dsh_settings (conversation,policy,model,effort,allow_subagents)
                         VALUES ('chat','allow_override','deepseek-flash','low',0)""",
                    """INSERT INTO dsh_launch_settings (id,model,effort,allow_subagents)
                         VALUES ('legacy','deepseek-flash','low',0)""",
            ):
                db.execute(statement)
        self.assertEqual(self.version(), routing.SCHEMA_VERSION)

    def version(self):
        with closing(sqlite3.connect(routing.database())) as db:
            return db.execute("PRAGMA user_version").fetchone()[0]

    def insert_job(self, db, job_id, *, executor, requested=""):
        db.execute("""INSERT INTO jobs (id,conversation,prompt,cwd,mode,effort,resume,executor,status,
            created,updated,requested_codex_model) VALUES (?,'chat','task',?,'read-only','low','',?,'pending',1,2,?)""",
            (job_id, str(self.cwd), executor, requested))

    def test_upstream_v20_installs_omp_schema_without_changing_user_version(self):
        with routing.connection() as db:
            columns = {column["name"] for column in db.execute("PRAGMA table_info(jobs)")}
            self.assertIn("context_action", columns)
            self.assertNotIn("requested_omp_model", columns)
            self.assertNotIn("requested_omp_allow_subagents", columns)
            self.assertIsNone(db.execute("""SELECT 1 FROM sqlite_master WHERE name IN
                ('omp_schema_meta', 'executor_settings', 'executor_launch_settings')""").fetchone())
        with patch.object(routing, "executable", return_value=None):
            self.assertIsNone(routing.context_state("chat")["pending_choice"])
        routing.migrate_existing_database()
        self.assertEqual(self.version(), routing.SCHEMA_VERSION)
        with closing(sqlite3.connect(routing.database())) as db:
            db.row_factory = sqlite3.Row
            tables = {row["name"]: row["sql"] for row in db.execute("SELECT name,sql FROM sqlite_master")}
            self.assertTrue({"conversation_settings", "dsh_settings", "dsh_launch_settings",
                             "executor_settings", "executor_launch_settings", "omp_schema_meta",
                             "jobs_model_insert", "jobs_model_update"} <= set(tables))
            for name in ("jobs_model_insert", "jobs_model_update"):
                self.assertIn("NEW.executor <> 'codex'", tables[name])
            self.assertEqual(db.execute("SELECT version FROM omp_schema_meta WHERE id=1").fetchone()[0], 1)
            self.assertEqual(tuple(db.execute(
                "SELECT policy,model,effort,speed FROM conversation_settings WHERE conversation='chat'").fetchone()),
                ("allow_override", "local/codex", "high", "fast"))
            self.assertEqual(tuple(db.execute(
                "SELECT policy,model,effort,allow_subagents FROM dsh_settings WHERE conversation='chat'").fetchone()),
                ("allow_override", "deepseek-flash", "low", 0))
            self.assertEqual(tuple(db.execute(
                "SELECT model,effort,allow_subagents FROM dsh_launch_settings WHERE id='legacy'").fetchone()),
                ("deepseek-flash", "low", 0))
            self.assertEqual([tuple(row) for row in db.execute("""SELECT conversation,executor,policy,model,effort,
                allow_subagents FROM executor_settings ORDER BY executor""")],
                [("chat", "codex", "allow_override", "local/codex", "high", 1),
                 ("chat", "dsh", "allow_override", "deepseek-flash", "low", 0)])
            columns = [row["name"] for row in db.execute("PRAGMA table_info(executor_launch_settings)")]
            self.assertEqual(columns, ["id", "executor", "model", "effort", "allow_subagents"])
            job_columns = {row["name"] for row in db.execute("PRAGMA table_info(jobs)")}
            self.assertTrue({"context_action", "requested_omp_model", "requested_omp_allow_subagents"} <= job_columns)
        first = self.snapshot()
        routing.migrate_existing_database()
        self.assertEqual(self.snapshot(), first)

    def test_legacy_omp_v16_reads_and_migrates_without_context_action(self):
        routing.migrate_existing_database()
        with routing.connection() as db, db:
            for statement in (
                "DROP TABLE omp_schema_meta",
                "DROP TABLE global_defaults",
                "DROP TABLE executor_requests",
                "DROP INDEX project_writes",
                "DROP INDEX checkout_source",
                "ALTER TABLE new_chat_model_settings DROP COLUMN speed",
                "ALTER TABLE conversation_settings DROP COLUMN workspace_mode",
                "ALTER TABLE conversation_settings DROP COLUMN default_executor",
                "ALTER TABLE jobs DROP COLUMN context_action",
                "ALTER TABLE jobs DROP COLUMN requested_workspace_mode",
                "ALTER TABLE jobs DROP COLUMN workspace_source",
                "ALTER TABLE jobs DROP COLUMN workspace_checkout",
                "PRAGMA user_version=16",
            ):
                db.execute(statement)
            db.execute("UPDATE jobs SET native_session_id='codex-session',native_turn_id='codex-turn' WHERE id='legacy'")
            db.execute("""INSERT INTO jobs (id,conversation,prompt,cwd,mode,effort,resume,executor,status,
                created,started,updated,trace,native_session_id,requested_omp_model,requested_omp_allow_subagents)
                VALUES ('omp-job','chat','task',?,'read-only','low','','omp','completed',1,1,2,'{}',?,'vendor/model-a',0)""",
                (str(self.cwd), SESSION))
            db.execute("""INSERT INTO executor_settings VALUES ('chat','omp','allow_override','vendor/model-a','high',0)""")
            db.execute("""INSERT INTO executor_launch_settings VALUES ('omp-job','omp','vendor/model-a','low',0)""")

        with routing.connection() as db:
            self.assertFalse(updates.running_dispatches(db, dashboard_server.DISPATCH_LOG))
        fingerprint = dashboard_server.conversation_fingerprint("chat")
        self.assertEqual({row[0]: row[-1] for row in fingerprint[1]}, {"legacy": None, "omp-job": None})
        for summary_only in (False, True):
            with self.subTest(summary_only=summary_only):
                sessions = []
                routing.merge_sessions(sessions, 10, (), dashboard_server._resolve_repo_identity,
                                       dashboard_server.fmt_ts, "chat", summary_only=summary_only)
                self.assertEqual({did for session in sessions for did in session["dispatch_ids"]},
                                 {"legacy", "omp-job"})
        self.assertEqual(self.version(), 16)

        routing.migrate_existing_database()
        self.assertEqual(self.version(), routing.SCHEMA_VERSION)
        with routing.connection() as db:
            self.assertEqual(db.execute("SELECT version FROM omp_schema_meta WHERE id=1").fetchone()[0], 1)
            for table, columns in (
                ("jobs", {"context_action", "requested_workspace_mode", "workspace_source", "workspace_checkout"}),
                ("conversation_settings", {"workspace_mode", "default_executor"}),
                ("new_chat_model_settings", {"speed"}),
                ("global_defaults", {"default_executor", "workspace_mode"}),
                ("executor_requests", {"conversation", "executor", "confirmed"}),
            ):
                self.assertTrue(columns <= {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}, table)
            self.assertEqual(tuple(db.execute("""SELECT requested_omp_model,requested_omp_allow_subagents,context_action
                FROM jobs WHERE id='omp-job'""").fetchone()), ("vendor/model-a", 0, None))
            self.assertEqual(routing.executor_conversation_settings(db, "chat", "omp"),
                             ("allow_override", "vendor/model-a", "high", 0))
            self.assertEqual(tuple(db.execute("""SELECT executor,model,effort,allow_subagents
                FROM executor_launch_settings WHERE id='omp-job'""").fetchone()), ("omp", "vendor/model-a", "low", 0))

    def test_triggers_reject_requested_codex_models_on_omp_and_dsh(self):
        routing.migrate_existing_database()
        with closing(sqlite3.connect(routing.database())) as db:
            for executor in ("omp", "dsh"):
                with self.subTest(executor=executor):
                    with self.assertRaisesRegex(sqlite3.IntegrityError, "invalid explicit Codex model dispatch"):
                        self.insert_job(db, executor + "-job", executor=executor, requested="gpt-only")
            # Codex itself may still carry one.
            self.insert_job(db, "codex-job", executor="codex", requested="gpt-only")
            # The update trigger protects a row that changes executor or model.
            with self.assertRaisesRegex(sqlite3.IntegrityError, "invalid explicit Codex model dispatch"):
                db.execute("UPDATE jobs SET executor='omp' WHERE id='codex-job'")
            self.insert_job(db, "omp-plain", executor="omp")
            with self.assertRaisesRegex(sqlite3.IntegrityError, "invalid explicit Codex model dispatch"):
                db.execute("UPDATE jobs SET requested_codex_model='gpt-only' WHERE id='omp-plain'")
            db.execute("""UPDATE jobs SET status='running',launch_codex_model='gpt-only' WHERE id='codex-job'""")
            self.assertEqual(db.execute("SELECT launch_codex_model FROM jobs WHERE id='codex-job'").fetchone()[0],
                             "gpt-only")
            db.commit()

    def test_outdated_omp_marker_reruns_migration_without_rewriting_upstream_version(self):
        routing.migrate_existing_database()
        first = self.snapshot()
        with routing.connection() as db, db:
            db.execute("UPDATE omp_schema_meta SET version=0")
            db.execute("PRAGMA user_version=20")
        with routing.connection(True):
            pass
        self.assertEqual(self.version(), routing.SCHEMA_VERSION)
        self.assertEqual(self.snapshot(), first)

    def test_worker_reuses_connection_only_after_omp_migration(self):
        with routing.worker_database():
            with routing.connection() as first:
                pass
            with routing.connection() as second:
                self.assertIsNot(first, second)
            with routing.connection(True) as db:
                self.assertEqual(db.execute("SELECT version FROM omp_schema_meta WHERE id=1").fetchone()[0], 1)
        with routing.worker_database():
            with routing.connection() as first:
                pass
            with routing.connection() as second:
                self.assertIs(first, second)

    def snapshot(self):
        with closing(sqlite3.connect(routing.database())) as db:
            db.row_factory = sqlite3.Row
            schema = sorted(tuple(row) for row in db.execute(
                "SELECT type,name,sql FROM sqlite_master ORDER BY type,name"))
            settings = sorted(tuple(row) for row in db.execute(
                "SELECT * FROM executor_settings ORDER BY executor"))
            columns = [tuple(row) for row in db.execute("PRAGMA table_info(jobs)")]
            marker = [tuple(row) for row in db.execute("SELECT * FROM omp_schema_meta")]
            return schema, settings, columns, marker

    def test_omp_job_keeps_its_requested_model_and_subagent_flag(self):
        routing.migrate_existing_database()
        with closing(sqlite3.connect(routing.database())) as db:
            db.execute("""INSERT INTO jobs (id,conversation,prompt,cwd,mode,effort,resume,executor,status,
                created,updated,requested_omp_model,requested_omp_allow_subagents)
                VALUES ('omp-job','chat','task',?,'read-only','low','','omp','pending',1,2,'vendor/model-a',0)""",
                (str(self.cwd),))
            db.commit()
            self.assertEqual(tuple(db.execute("""SELECT requested_omp_model,requested_omp_allow_subagents
                FROM jobs WHERE id='omp-job'""").fetchone()), ("vendor/model-a", 0))


# ---------------------------------------------------------------------------
# 10. Three-executor routing and UI state
# ---------------------------------------------------------------------------


class OmpRoutingTests(TempHome):
    job = continuation.ContinueTests.job

    def setUp(self):
        super().setUp()
        self.patch(routing, "discover_executable", return_value=None)
        # Availability is always explicit here; never probe the real machine.
        self.patch(routing, "executable", return_value=None)
        self.spawn = MagicMock()
        self.spawn.return_value.pid = os.getpid()
        native_popen = subprocess.Popen

        def launch(args, **kwargs):
            return (native_popen if args[0] == "git" else self.spawn)(args, **kwargs)

        self.patch(subprocess, "Popen", new=launch)
        # The panel reads Codex quota state; keep it inside this temporary home.
        self.patch(dashboard_server, "latest_codex_quota", return_value=None)

    def available(self, *names):
        return patch.object(routing, "executable",
                            side_effect=lambda name: "/fake/" + name if name in names else None)

    def test_context_state_exposes_all_three_executors_and_omp_presets(self):
        self.assertEqual(routing.EXECUTORS, ("codex", "dsh", "omp"))
        with self.available("dsh", "omp"):
            state = routing.context_state("chat")
        self.assertEqual(set(state["executors"]), {"codex", "dsh", "omp"})
        self.assertFalse(state["executors"]["codex"]["available"])
        self.assertTrue(state["executors"]["dsh"]["available"])
        self.assertTrue(state["executors"]["omp"]["available"])
        self.assertTrue(state["executors"]["codex"]["reason"])
        for key in ("omp_model_policy", "default_omp_model", "next_omp_effort", "omp_allow_subagents"):
            self.assertIn(key, state)
        self.assertEqual((state["omp_model_policy"], state["default_omp_model"],
                          state["next_omp_effort"], state["omp_allow_subagents"]),
                         ("inherit_only", None, None, True))

    def test_omp_settings_round_trip_and_leave_the_legacy_tables_alone(self):
        routing.save_omp_model_settings("chat", policy="allow_override", model="vendor/model-a",
                                        effort="xhigh", allow_subagents=False)
        with self.available("omp"):
            state = routing.context_state("chat")
        self.assertEqual((state["omp_model_policy"], state["default_omp_model"],
                          state["next_omp_effort"], state["omp_allow_subagents"]),
                         ("allow_override", "vendor/model-a", "xhigh", False))
        with routing.connection() as db:
            self.assertEqual(tuple(db.execute("""SELECT policy,model,effort,allow_subagents
                FROM executor_settings WHERE conversation='chat' AND executor='omp'""").fetchone()),
                ("allow_override", "vendor/model-a", "xhigh", 0))
            self.assertEqual(tuple(db.execute(
                "SELECT policy,model,effort,speed FROM conversation_settings WHERE conversation='chat'").fetchone()),
                ("inherit_only", None, None, "inherit"))
            self.assertEqual(tuple(db.execute(
                "SELECT policy,model,effort,allow_subagents FROM dsh_settings WHERE conversation='chat'").fetchone()),
                ("inherit_only", None, None, 1))

    def test_new_chat_omp_default_previews_and_launches(self):
        routing.save_new_chat_models("omp", policy="allow_override", model="vendor/new-model",
                                     effort="low", allow_subagents=True)
        routing.save_global_defaults(default_executor="omp", workspace_mode="in-place")
        with self.available("codex", "dsh", "omp"):
            preview = routing.context_state("fresh")
        self.assertEqual(preview["global_defaults"]["default_executor"], "omp")
        self.assertEqual(preview["global_defaults"]["omp"]["model"], "vendor/new-model")
        self.assertEqual(preview["workspace_mode"], "in-place")
        self.assertEqual((preview["omp_model_policy"], preview["default_omp_model"],
                          preview["next_omp_effort"], preview["omp_allow_subagents"]),
                         ("allow_override", "vendor/new-model", "low", True))
        self.assertIsNone(preview["default_codex_model"])
        with self.available("codex", "dsh", "omp"):
            routing.prepare("fresh", "first", "task", str(self.cwd), "read-only")
            routed = routing.context_state("fresh")["route_executor"]
        job = self.job("first")
        self.assertEqual(job["executor"], "omp")
        with routing.connection() as db:
            self.assertEqual(tuple(db.execute("""SELECT executor,model,effort,allow_subagents
                FROM executor_launch_settings WHERE id='first'""").fetchone()),
                ("omp", "vendor/new-model", "low", 1))
        self.assertEqual(routed, "omp")

    def test_switch_to_omp_before_first_dispatch_respects_workspace_mode(self):
        subprocess.run(["git", "init", "-q", str(self.cwd)], check=True)
        routing.save_global_defaults(default_executor="codex")
        with self.available("codex", "omp"):
            for chat, mode, suggestion, isolate in (
                ("in-place-default", "in-place", None, False),
                ("in-place-worktree", "in-place", "worktree", True),
                ("auto-worktree", "auto", "worktree", True),
                ("worktree-default", "worktree", None, True),
            ):
                with self.subTest(case=chat):
                    routing.save_workspace_mode(chat, mode)
                    reply = server.set_monitor_executor("omp", chat)
                    self.assertFalse(reply.model_dump(by_alias=True).get("isError"), reply)
                    with routing.connection() as db:
                        self.assertEqual(tuple(routing.executor_request(db, chat)), ("omp", 1))
                    receipt = routing.prepare(chat, chat, "edit", str(self.cwd), workspace_mode=suggestion)
                    self.assertEqual(receipt["executor"], "omp")
                    job = self.job(chat)
                    self.assertEqual(bool(json.loads(job["trace"])["workspace_plan"]["target"]), isolate)
                    with routing.connection() as db:
                        self.assertIsNone(routing.executor_request(db, chat))
                    worker.save(job, {"workdir": str(self.cwd)}, "completed")
            # Fixed worktree requires panel confirmation before weakening to in-place.
            routing.save_workspace_mode("worktree-exception", "worktree")
            reply = server.set_monitor_executor("omp", "worktree-exception")
            self.assertFalse(reply.model_dump(by_alias=True).get("isError"), reply)
            pending = routing.prepare("worktree-exception", "worktree-exception", "edit", str(self.cwd),
                                      workspace_mode="in-place")
            self.assertEqual(pending["status"], "pending")
            self.assertTrue(pending.get("workspace_confirmation"))
            receipt = routing.choose("worktree-exception", "omp", "worktree-exception",
                                     panel_workspace="worktree")
            self.assertEqual(receipt["executor"], "omp")
            job = self.job("worktree-exception")
            self.assertTrue(bool(json.loads(job["trace"])["workspace_plan"]["target"]))
            with routing.connection() as db:
                self.assertIsNone(routing.executor_request(db, "worktree-exception"))
            worker.save(job, {"workdir": str(self.cwd)}, "completed")

    def test_choose_routes_to_omp(self):
        with routing.connection(True) as db:
            db.execute("""INSERT INTO jobs (id,conversation,prompt,cwd,mode,effort,resume,status,created,updated)
                VALUES ('pending','chat','task',?,'read-only','low','','pending',1,2)""", (str(self.cwd),))
        with self.available("omp"):
            receipt = routing.choose("chat", "omp", "pending")
            self.assertEqual((receipt["executor"], receipt["status"]), ("omp", "running"))
        self.assertEqual(self.job("pending")["executor"], "omp")
        with routing.connection() as db:
            self.assertEqual(db.execute("SELECT executor FROM routes WHERE conversation='chat'").fetchone()[0], "omp")
            self.assertEqual(tuple(db.execute(
                "SELECT executor,model,effort,allow_subagents FROM executor_launch_settings WHERE id='pending'").fetchone()),
                ("omp", None, None, 1))

    def test_requested_omp_model_on_a_codex_dispatch_is_rejected(self):
        routing.save_omp_model_settings("chat", policy="allow_override")
        with self.available("codex", "omp"):
            routing.prepare("chat", "pending", "task", str(self.cwd), "read-only", omp_model="vendor/model-a")
            with self.assertRaises(routing.ModelPolicyError) as caught:
                routing.choose("chat", "codex", "pending")
        self.assertEqual(caught.exception.code, "model_requires_omp")

    def test_panel_state_reports_three_availability_entries(self):
        with self.available("omp"):
            result = server.open_codex_monitor()
        state = result.model_dump(by_alias=True)["structuredContent"]
        self.assertEqual(set(state["executors"]), {"codex", "dsh", "omp"})
        self.assertTrue(state["executors"]["omp"]["available"])
        self.assertFalse(state["executors"]["codex"]["available"])
        self.assertFalse(state["executors"]["dsh"]["available"])
        self.assertEqual((state["omp_model_policy"], state["omp_allow_subagents"], state["executors"]["omp"]["available"]),
                         ("inherit_only", True, True))

    def test_continue_monitor_dispatch_dedup_key_includes_omp_fields(self):
        captured = []

        def fake_continue(*args, **kwargs):
            captured.append((args[2], kwargs.get("omp_model"), kwargs.get("omp_allow_subagents")))
            return {"dispatch_id": args[2], "executor": "omp", "status": "running", "replayed": False}

        with patch.object(routing, "continue_dispatch", side_effect=fake_continue), \
             patch.object(server, "_compact_state", return_value={"route_executor": "omp", "pending_choice": None}):
            server.continue_monitor_dispatch("parent-1", "same reply", conversation_id="chat", omp_model="vendor/a", omp_allow_subagents=True)
            server.continue_monitor_dispatch("parent-1", "same reply", conversation_id="chat", omp_model="vendor/a", omp_allow_subagents=True)
            server.continue_monitor_dispatch("parent-1", "same reply", conversation_id="chat", omp_model="vendor/b", omp_allow_subagents=True)
            server.continue_monitor_dispatch("parent-1", "same reply", conversation_id="chat", omp_model="vendor/a", omp_allow_subagents=False)
        ids = [entry[0] for entry in captured]
        self.assertEqual(ids[0], ids[1])
        self.assertNotEqual(ids[0], ids[2])
        self.assertNotEqual(ids[0], ids[3])
        self.assertNotEqual(ids[2], ids[3])


if __name__ == "__main__":
    unittest.main()
