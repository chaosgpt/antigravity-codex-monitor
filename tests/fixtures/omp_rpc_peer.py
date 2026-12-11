"""Strict `omp --mode rpc-ui` peer run in its own process by test_omp_dispatch.

Frames are JSON lines: commands on stdin, responses/session events/extension UI
requests on stdout. The scenario is keyed by the prompt text so one fixture
covers the round trip, approvals, questioning, steering, cancellation and the
launch-flag checks. Everything the test asserts on is recorded beside the peer's
working directory.
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time


READY = {"type": "ready", "protocolVersion": 1, "supportedProtocolVersions": [1, 2],
         "maxFrameBytes": 1048576, "maxReassembledFrameBytes": 67108864,
         "supportsBashExcludeFromContext": True}

SESSION_ID = "0b7c2f1e-6a4d-4c8e-9f10-2d3a4b5c6d7e"

WRITE = threading.Lock()
HERE = Path.cwd()
RECORD = {
    "argv": HERE / "omp-argv.jsonl",
    "commands": HERE / "omp-commands.jsonl",
    "responses": HERE / "omp-ui-responses.jsonl",
}


def reset_records():
    for path in RECORD.values():
        path.unlink(missing_ok=True)


def append(path, value):
    with WRITE, path.open("a", encoding="utf-8") as stream:
        stream.write(json.dumps(value, ensure_ascii=False) + "\n")


def send(frame):
    with WRITE:
        sys.stdout.write(json.dumps(frame, ensure_ascii=False) + "\n")
        sys.stdout.flush()


def read():
    line = sys.stdin.readline()
    if not line:
        return None
    try:
        value = json.loads(line)
    except ValueError:
        return {}
    return value if isinstance(value, dict) else {}


def respond(request, data=None, *, success=True, error=None, code=None, command=None):
    frame = {"type": "response", "id": request.get("id"), "command": command or request.get("type"), "success": success}
    if success:
        frame["data"] = data if data is not None else {}
    else:
        frame["error"] = error or "request failed"
        if code:
            frame["code"] = code
    send(frame)


def parse(argv):
    flags = {}
    index = 0
    while index < len(argv):
        key = argv[index]
        if key.startswith("--") and index + 1 < len(argv) and not argv[index + 1].startswith("--"):
            flags[key] = argv[index + 1]
            index += 2
        else:
            flags[key] = True
            index += 1
    return flags


def session_identity(resume):
    """A resumed session file names the native session it stores."""
    if not resume:
        return SESSION_ID, HERE / "omp-session.jsonl"
    if os.sep in resume or "/" in resume:
        path = Path(resume)
        session = SESSION_ID
        try:
            for line in path.read_text(encoding="utf-8").splitlines():
                value = json.loads(line)
                if isinstance(value, dict) and isinstance(value.get("sessionId"), str):
                    session = value["sessionId"]
                    break
        except (OSError, ValueError):
            pass
        return session, path
    return resume, HERE / "omp-session.jsonl"


class Peer:
    def __init__(self, argv):
        self.argv = argv
        self.flags = parse(argv)
        resumed = self.flags.get("--resume")
        self.session, self.session_file = session_identity(resumed if isinstance(resumed, str) else "")
        self.message_stamp = 1_700_000_000_000
        self.overlay = self.flags.get("--config")
        self.cancel_sent = threading.Event()

    # -- bookkeeping -------------------------------------------------------

    def record_overlay(self):
        if isinstance(self.overlay, str) and Path(self.overlay).is_file():
            shutil.copyfile(self.overlay, HERE / "omp-overlay.yml")

    def ensure_session_file(self):
        path = Path(self.session_file)
        if not path.is_file():
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps({"type": "session", "sessionId": self.session,
                                        "cwd": str(HERE)}) + "\n", encoding="utf-8")
        self.session_file = path.resolve()

    def state(self):
        return {"model": {"id": "vendor/model-a", "name": "Model A", "provider": "vendor"},
                "thinkingLevel": "high", "configuredThinkingLevel": "high",
                "thinkingLevels": ["off", "low", "medium", "high", "max"],
                "sessionId": self.session, "sessionFile": str(self.session_file),
                "isStreaming": False, "queuedMessages": []}

    def stats(self):
        return {"sessionFile": str(self.session_file), "sessionId": self.session,
                "userMessages": 1, "assistantMessages": 2, "toolCalls": 2, "toolResults": 2,
                "totalMessages": 5,
                "tokens": {"input": 10, "output": 5, "reasoning": 1, "cacheRead": 3,
                           "cacheWrite": 2, "total": 18},
                "premiumRequests": 0, "cost": 0.0123,
                "contextUsage": {"used": 1234, "limit": 200000}}

    # -- framing -----------------------------------------------------------

    def answer(self, frame):
        """Answer the commands the transport sends outside a scenario."""
        kind = frame.get("type")
        if kind == "get_state":
            respond(frame, self.state())
        elif kind == "get_session_stats":
            respond(frame, self.stats())
        elif kind == "set_ask_dialog":
            respond(frame, {"enabled": bool(frame.get("enabled"))})
        else:
            return False
        return True

    def next_frame(self):
        """The next frame that is not one of the transport's own bookkeeping commands."""
        while True:
            frame = read()
            if frame is None:
                return None
            append(RECORD["commands"], frame)
            if self.answer(frame):
                continue
            if frame.get("type") == "extension_ui_response":
                append(RECORD["responses"], frame)
            return frame

    def expect(self, kind):
        while True:
            frame = self.next_frame()
            if frame is None:
                raise SystemExit(f"peer reached EOF while waiting for {kind}")
            if frame.get("type") == kind:
                return frame

    def request(self, rpc_id, method, **fields):
        send({"type": "extension_ui_request", "id": rpc_id, "method": method, **fields})

    def stream(self, message_id, *deltas):
        """One assistant message: a message_start, text deltas, then message_end."""
        text = ""
        for index, delta in enumerate(deltas):
            text += delta
            message = {"role": "assistant", "content": [{"type": "text", "text": text}],
                       "model": "vendor/model-a", "provider": "vendor", "usage": {},
                       "stopReason": "stop", "timestamp": self.message_stamp}
            send({"type": "message_start" if index == 0 else "message_update",
                  "messageId": message_id, "message": message,
                  "assistantMessageEvent": {"type": "text_delta", "delta": delta}})
        send({"type": "message_end", "messageId": message_id,
              "message": {"role": "assistant", "content": [{"type": "text", "text": text}],
                          "model": "vendor/model-a", "provider": "vendor", "usage": {},
                          "stopReason": "stop", "timestamp": self.message_stamp},
              "assistantMessageEvent": {"type": "text_delta", "delta": ""}})

    def prompt_result(self, prompt_id, status="completed", error=None):
        frame = {"type": "prompt_result", "id": prompt_id, "status": status, "sessionSettled": True}
        if error:
            frame["error"] = {"message": error}
        send(frame)

    # -- scenarios ---------------------------------------------------------

    def roundtrip(self, prompt_id):
        send({"type": "agent_start"})
        send({"type": "turn_start"})
        self.stream("m1", "Working ", "on it")
        send({"type": "tool_execution_start", "toolCallId": "call-1", "toolName": "bash",
              "args": {"command": "printf hi"}})
        send({"type": "tool_execution_update", "toolCallId": "call-1", "toolName": "bash",
              "partialResult": "hi\n"})
        send({"type": "tool_execution_end", "toolCallId": "call-1", "toolName": "bash",
              "result": {"content": [{"type": "text", "text": "hi\n[exit code: 7]"}]}, "isError": False})
        send({"type": "tool_execution_start", "toolCallId": "call-2", "toolName": "edit",
              "args": {"path": "x.txt", "old_string": "old", "new_string": "new"}})
        send({"type": "tool_execution_end", "toolCallId": "call-2", "toolName": "edit",
              "result": {"content": [{"type": "text", "text": "updated"}]}, "isError": False})
        send({"type": "tool_execution_start", "toolCallId": "call-3", "toolName": "bash",
              "args": {"command": "npm test"}})
        send({"type": "tool_stream_update", "toolCallId": "call-3", "toolName": "bash",
              "partialResult": "live "})
        send({"type": "tool_execution_update", "toolCallId": "call-3", "toolName": "bash",
              "partialResult": "live output"})
        self.stream("m2", "All done.")
        send({"type": "agent_end", "isTerminal": True, "yielded": True,
              "messages": [{"role": "assistant", "content": [{"type": "text", "text": "All done."}],
                            "model": "vendor/model-a", "provider": "vendor", "stopReason": "stop"}]})
        send({"type": "turn_end"})
        send({"type": "session_settled"})
        self.prompt_result(prompt_id)

    def approval(self, prompt_id):
        for rpc_id, command in (("approve-accept", "touch build/out"), ("approve-decline", "rm -rf build")):
            self.request(rpc_id, "confirm", title="Run shell command?", message="OMP wants to run a shell command",
                         reason="read-only boundary", command=command)
            self.expect("extension_ui_response")
        self.prompt_result(prompt_id)

    def questions(self, prompt_id):
        self.request("ui-select", "select", title="Which path?", options=["A", "B"],
                     optionDetails=[{"description": "First"}, {"description": "Second"}], initialIndex=1)
        self.expect("extension_ui_response")
        self.request("ui-input", "input", title="Name?", prefill="bob")
        self.expect("extension_ui_response")
        self.request("ui-ask", "ask", questions=[
            {"id": "q1", "header": "Pick one", "question": "Which one?",
             "options": [{"label": "A", "description": "first"}, {"label": "B"}]},
            {"id": "q2", "header": "More", "question": "Anything else?", "multi": True,
             "options": [{"label": "X"}, {"label": "Y"}]}])
        self.expect("extension_ui_response")
        self.request("ui-form", "form", html=(
            '<form><input type="radio" name="size" value="s"><input type="radio" name="size" value="m">'
            '<input type="checkbox" name="opts" value="x"><input type="checkbox" name="opts" value="y">'
            '<input type="text" name="note" placeholder="Notes"></form>'))
        self.expect("extension_ui_response")
        # The monitor never answers this one; a cancel frame must dismiss it.
        self.request("gone", "select", title="Never answered", options=["A"])
        watcher = threading.Thread(target=self.cancel_watcher, daemon=True)
        watcher.start()
        self.cancel_sent.wait(timeout=20)
        # One-way notifications must be ignored without a reply.
        self.request("ntf", "notify", message="heads up")
        self.request("widget", "setWidget", widget={"lines": ["status"]})
        send({"type": "notice", "message": "question round trip finished"})
        self.prompt_result(prompt_id)

    def cancel_watcher(self):
        trigger = HERE / "omp-cancel-trigger"
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if trigger.exists():
                self.request("cancel-gone", "cancel", targetId="gone")
                self.cancel_sent.set()
                return
            time.sleep(0.01)

    def steer(self, prompt_id):
        first = self.next_frame()
        while first is not None and first.get("type") not in ("steer", "follow_up"):
            first = self.next_frame()
        if first is None:
            raise SystemExit("peer reached EOF while waiting for a steer")
        respond(first, {"queued": True}, command=first.get("type"))
        second = self.next_frame()
        while second is not None and second.get("type") not in ("steer", "follow_up"):
            second = self.next_frame()
        if second is not None:
            respond(second, {"queued": True}, command=second.get("type"))
        self.prompt_result(prompt_id)

    def late_steer(self, prompt_id):
        frame = self.next_frame()
        while frame is not None and frame.get("type") not in ("steer", "follow_up"):
            frame = self.next_frame()
        if frame is None:
            raise SystemExit("peer reached EOF while waiting for a late steer")
        # The turn yields first; the worker must then apply the steer's fallback.
        self.prompt_result(prompt_id)
        respond(frame, success=False, error="no active turn", code="no_active_turn",
                command=frame.get("type"))

    def abort(self, prompt_id):
        sleeper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        append(HERE / "omp-peer-pids.json", {"peer": os.getpid(), "child": sleeper.pid})
        self.request("cancel-me", "select", title="Pick before abort?", options=["A", "B"])
        abort = self.expect("abort")
        append(HERE / "omp-abort.json", abort)
        self.expect("extension_ui_response")
        self.prompt_result(prompt_id, "aborted", error="aborted by host")

    def quiet(self, prompt_id):
        self.prompt_result(prompt_id)

    def run_prompt(self, frame):
        prompt_id = frame.get("id")
        respond(frame, {"status": "streaming", "queued": True})
        scenario = frame.get("message")
        if scenario == "roundtrip":
            self.roundtrip(prompt_id)
        elif scenario == "approval":
            self.approval(prompt_id)
        elif scenario == "questions":
            self.questions(prompt_id)
        elif scenario == "steer":
            self.steer(prompt_id)
        elif scenario == "late-steer-continue":
            self.late_steer(prompt_id)
        elif scenario == "late-steer-fail":
            self.late_steer(prompt_id)
        elif scenario == "cancel":
            self.abort(prompt_id)
        else:
            self.quiet(prompt_id)

    def serve(self):
        while True:
            frame = read()
            if frame is None:
                return
            append(RECORD["commands"], frame)
            if self.answer(frame):
                continue
            kind = frame.get("type")
            if kind == "prompt":
                self.run_prompt(frame)
            elif kind in ("steer", "follow_up"):
                respond(frame, {"queued": True}, command=kind)
            elif kind == "abort":
                respond(frame, {"aborted": True})
            elif kind == "extension_ui_response":
                append(RECORD["responses"], frame)


def main():
    for stream in (sys.stdin, sys.stdout):
        try:
            stream.reconfigure(encoding="utf-8")
        except (AttributeError, ValueError):
            pass
    peer = Peer(sys.argv[1:])
    reset_records()
    append(RECORD["argv"], {"argv": sys.argv[1:], "cwd": str(HERE),
                            "flags": peer.flags})
    peer.record_overlay()
    peer.ensure_session_file()
    append(HERE / "omp-peer-pids.json", {"peer": os.getpid(), "child": None})
    send(READY)
    peer.serve()


if __name__ == "__main__":
    main()
