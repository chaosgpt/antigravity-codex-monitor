"""A single Monitor attempt owns one `omp --mode rpc-ui` process and one native turn.

omp's rpc-ui mode speaks a bidirectional JSON-lines protocol over stdio: commands
and host replies are JSON lines on stdin, responses, session events and extension
UI requests are JSON lines on stdout. Frames are discriminated by `type`; commands
carry an `id` and are answered by `{"type": "response", "id": ...}`.

This module mirrors `codex_app_server`'s single-attempt/single-turn state machine
rather than driving omp's print mode, because Monitor needs in-turn approvals,
steering and questions.
"""
from monitor_language import localize
from collections import deque
from html.parser import HTMLParser
import hashlib
import json
import os
import pathlib
import queue
import re
import socket
import subprocess
import tempfile
import time
import uuid

import dispatch_log
import dsh_control
import dsh_file_changes
from interaction_io import APPROVAL_OPTIONS, answer_values, stdout_queue
from question_detect import detect_text_question
import routing


TRANSPORT_KIND = "omp_rpc_ui"

# `questions.source` carries a CHECK constraint from schema v9 that only admits the
# original Codex/DSH vocabulary. Widening it needs a table rebuild that SQLite can
# only do by dropping a table three others reference with ON DELETE CASCADE, which
# would erase every stored reply. omp therefore reuses the two structured-RPC
# sources and records its own transport and UI method inside the question payload.
RPC_QUESTION_SOURCE = "codex_rpc"
RPC_APPROVAL_SOURCE = "codex_approval"

# Write and execute tools a read-only dispatch must never reach. A `tools.approval`
# override outranks every approval mode, so these denies also hold when a project
# config or `--approval-mode` would otherwise widen the sandbox.
READ_ONLY_DENY = ("edit", "write", "ast_edit", "eval", "debug")

# Read-only bash allowlist. omp matches these patterns against the whole command
# line and only understands '*', so `bash.allowCompoundCommands: false` plus a
# literal prefix keeps `git status && rm -rf /` from matching `git status*`.
# Every other command falls through to a Monitor approval card.
#
# Residual risk: a pattern cannot see shell redirection, so an allowlisted command
# that the user also redirects (`ls > out`) still runs unprompted. The verified
# boundary is the tool deny list, `maxRecursionDepth: 0` and `always-ask`; the
# allowlist only removes prompts for the common read-only commands.
READ_ONLY_BASH = (
    "git status*", "git diff*", "git log*", "git show*", "git branch*", "git rev-parse*",
    "git ls-files*", "git ls-tree*", "git blame*", "git describe*", "git shortlog*",
    "git remote*", "git config --get*", "git rev-list*", "git cat-file*", "git name-rev*",
    "ls*", "pwd", "cat*", "head*", "tail*", "wc*", "which*", "whereis*", "type*",
    "rg*", "grep*", "fd*", "file*", "stat*", "realpath*", "readlink*",
    "basename*", "dirname*", "cut*", "nl*", "tree*", "du*", "df*",
    "date*", "uname*", "hostname", "whoami", "id", "printenv*", "node --version",
    "npm --version", "python --version", "python3 --version", "go version",
    "rustc --version", "cargo --version", "git --version", "rg --version",
)

# Edit-shaped tools whose committed call becomes a Monitor `file_change` event.
FILE_TOOLS = {"edit": "update", "write": "write", "ast_edit": "update"}

PROMPT_COMPLETED, PROMPT_ABORTED, PROMPT_ERROR = "completed", "aborted", "error"

# omp refuses to resume or open a session a live process already owns. Report that
# as a plain user-facing cause instead of a raw error string.
OCCUPIED = re.compile(
    r"session_busy|already\s+(?:owned|held|in\s+use|active|leased)|"
    r"owned by an active|active write handle|another omp|lease", re.I)

# A steer or follow-up that arrived after the run yielded. omp acknowledges a
# queued message even when nothing is streaming, so the worker decides instead.
TURN_ENDED = re.compile(r"no (?:active|running) turn|not (?:streaming|running)|turn.*(?:ended|completed|finished)",
                        re.I)


def rpc_lines(stream):
    """JSON frames from omp's stdout, one per line."""
    return stdout_queue(stream)


def read_only_overlay():
    """The read-only overlay: controlled bash plus no write, execute or subagent path."""
    lines = [
        "# Monitor read-only sandbox. A `tools.approval` override outranks every",
        "# approval mode, so these denies hold even if a project config widens it.",
        "tools:",
        "  approvalMode: always-ask",
        "  approval:",
        "    bash: prompt",
    ]
    lines.extend(f"    {tool}: deny" for tool in READ_ONLY_DENY)
    lines += [
        "bash:",
        "  allowCompoundCommands: false",
        "  patterns:",
    ]
    for pattern in READ_ONLY_BASH:
        lines.append(f'    - match: "{pattern}"')
        lines.append("      approval: allow")
    lines += [
        "# Subagents would inherit the session's tools, so read-only turns forbid them.",
        "task:",
        "  maxRecursionDepth: 0",
    ]
    return "\n".join(lines) + "\n"


def subagent_overlay():
    return "# Monitor dispatch with the subagent tool disabled for this session.\ntask:\n  maxRecursionDepth: 0\n"


def overlay_text(mode, allow_subagents):
    """The overlay for one attempt, or None when the session needs no override."""
    if mode == "read-only":
        return read_only_overlay()
    if not allow_subagents:
        return subagent_overlay()
    return None


def resume_argument(job, path):
    """Prefer the recorded native session file so a moved worktree still resumes."""
    if path:
        candidate = pathlib.Path(path)
        if candidate.is_file():
            return str(candidate)
    return job["resume"] or ""


def launch_command(cli, job, overlay, resume):
    command = [cli, "--mode", "rpc-ui", "--cwd", job["cwd"], "--no-pty", "--no-title"]
    model = job["omp_model"] if "omp_model" in job.keys() else None
    if model:
        command += ["--model", model]
    effort = job["omp_effort"] if "omp_effort" in job.keys() else None
    if effort:
        command += ["--thinking", effort]
    if overlay:
        command += ["--config", overlay]
    if routing.dispatch_sandbox(job["mode"]) == "full-access":
        # Match the Codex/DSH default: no approval prompts for a write dispatch.
        command += ["--approval-mode", "yolo"]
    if resume:
        command += ["--resume", resume]
    return command


def tool_summary(tool, args):
    if not isinstance(args, dict):
        args = {}
    if tool == "bash":
        return args.get("command") or "bash"
    for key in ("path", "file_path", "filePath", "pattern", "url", "target"):
        value = args.get(key)
        if isinstance(value, str) and value:
            return f"{tool} {value}"
    return tool


def result_text(result):
    if isinstance(result, str):
        return result
    if isinstance(result, dict):
        content = result.get("content")
        if isinstance(content, list):
            parts = [block.get("text") for block in content
                     if isinstance(block, dict) and isinstance(block.get("text"), str)]
            if parts:
                return "\n".join(parts)
        for key in ("text", "output", "message", "error"):
            if isinstance(result.get(key), str):
                return result[key]
    if result is None:
        return ""
    try:
        return json.dumps(result, ensure_ascii=False)
    except (TypeError, ValueError):
        return str(result)


def message_text(message):
    """Concatenated text blocks of one assistant message, ignoring thinking and tool calls."""
    blocks = message.get("content") if isinstance(message, dict) else None
    if not isinstance(blocks, list):
        return ""
    return "\n".join(block.get("text", "") for block in blocks
                     if isinstance(block, dict) and block.get("type") == "text" and block.get("text"))


def exit_code(output):
    match = re.search(r"(?:^|\n)\[exit code: (-?\d+)\]\s*$", output)
    return int(match[1]) if match else None


def file_changes(tool, args, cwd):
    """Confirmed mutations of one finished edit-shaped call, as file_change rows."""
    kind = FILE_TOOLS.get(tool)
    if not kind or not isinstance(args, dict):
        return []
    path = args.get("path") or args.get("file_path")
    if not isinstance(path, str) or not path:
        return []
    diff = ""
    if tool == "edit":
        diff = dsh_file_changes.diff_text(args.get("old_string"), args.get("new_string"))
    return [{"path": dsh_file_changes.display_path(path, cwd), "kind": kind, "diff": diff}]


class FormParser(HTMLParser):
    """Control `name`s and their answer shapes from an extension `form` request.

    Monitor cannot render arbitrary HTML, so the request is projected onto the same
    keyed question shape as every other executor: grouped radios become one question,
    checkboxes a multi-select, and text-like inputs free-text answers.
    """

    TEXT_INPUTS = {"text", "number", "date", "email", "url", "search", "tel", "password", "time", "datetime-local"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.controls = []
        self._groups = {}
        self._select = None
        self._label = None
        self._text = []

    def handle_starttag(self, tag, attrs):
        attributes = {key: (value or "") for key, value in attrs}
        name = attributes.get("name")
        if tag == "textarea" and name:
            self.controls.append({"name": name, "kind": "text", "label": attributes.get("placeholder") or name,
                                  "options": [], "value": self._collect_text()})
        elif tag == "select" and name:
            self._select = {"name": name, "kind": "one" if "multiple" not in attributes else "many",
                            "label": name, "options": [], "value": attributes.get("value", "")}
            self.controls.append(self._select)
        elif tag == "option" and self._select is not None:
            self._select["options"].append(attributes.get("value") or self._collect_text())
        elif tag == "input" and name:
            kind = (attributes.get("type") or "text").lower()
            if kind in ("radio", "checkbox"):
                # Radios sharing a name are one question; a lone checkbox is a bool.
                group = self._groups.setdefault(name, {"name": name,
                                                       "kind": "many" if kind == "checkbox" else "one",
                                                       "label": attributes.get("aria-label") or name, "options": [],
                                                       "checked": [], "value": attributes.get("value", "")})
                label = attributes.get("value") or attributes.get("aria-label") or name
                if label not in group["options"]:
                    group["options"].append(label)
                if "checked" in attributes:
                    group["checked"].append(label)
                if group not in self.controls:
                    self.controls.append(group)
                group["kind"] = "many" if kind == "checkbox" else "one"
            elif kind == "hidden":
                pass
            elif kind in ("submit", "button", "reset", "image"):
                pass
            elif kind in ("radio", "checkbox"):
                pass
            else:
                self.controls.append({"name": name, "kind": "one" if kind in ("radio", "select") else "text",
                                      "label": attributes.get("placeholder") or attributes.get("aria-label") or name,
                                      "options": [], "value": attributes.get("value", "")})

    def _collect_text(self):
        text = "".join(self._text).strip()
        self._text = []
        return text

    def handle_data(self, data):
        self._text.append(data)

    def handle_endtag(self, tag):
        if tag == "select":
            self._select = None


def form_questions(html):
    parser = FormParser()
    try:
        parser.feed(html or "")
        parser.close()
    except Exception:
        return []
    questions = []
    for index, control in enumerate(parser.controls, 1):
        name = control.get("name")
        if not name:
            continue
        question = {"id": name, "header": control.get("label") or name, "question": control.get("label") or name,
                    "options": [{"label": option, "description": ""} for option in control.get("options") or []],
                    "allow_free_text": control["kind"] == "text"}
        if control["kind"] == "many":
            question["multiSelect"] = True
        if control.get("checked"):
            question["checked"] = list(control["checked"])
        elif control.get("value"):
            question["recommended"] = control["value"]
        if not question["options"] and control["kind"] != "text":
            # A select with no parsed options still accepts a free-text answer.
            question["allow_free_text"] = True
        questions.append(question)
    return questions


class RpcError(ValueError):
    def __init__(self, command, error, code=None):
        super().__init__(f"{command}: {error}")
        self.command = command
        self.message = error or ""
        self.code = code


class Turn:
    """One omp rpc-ui process, one prompt and one Monitor attempt."""

    def __init__(self, child, job, trace, entry, path, cancel, worker, resume_id):
        self.child = child
        self.lines = rpc_lines(child.stdout)
        self.worker = worker
        self.job, self.trace = job, trace
        self.entry, self.path, self.cancel = entry, path, cancel
        self.resume_id = resume_id
        self.seq = 0
        self.session = self.session_file = None
        self.models = {}
        self.prompt_id = None
        self.prompt_result = None
        self.end = None
        self.ui = {}            # Monitor question id -> pending extension UI request
        self.ui_by_rpc = {}     # omp request id -> Monitor question id
        self.pending = {}       # outbound command id -> ("reply" | "steer", row)
        self.items = {}         # toolCallId -> args
        self.commentary = {}    # message key -> event index
        self.message_key = None  # stable key for the assistant message streaming now
        self.message_seq = 0
        self.final_text = ""
        self.asked = set()
        self.early = deque()
        self.stop_deadline = self.finish_deadline = None
        self.next_poll = 0
        self.next_flush = 0
        self.dirty = False
        self.control = None

    # -- transport ---------------------------------------------------------

    def send(self, message):
        self.child.stdin.write(json.dumps(message, ensure_ascii=False) + "\n")
        self.child.stdin.flush()

    def call(self, command, **params):
        self.seq += 1
        self.send({"type": command, "id": self.seq, **params})
        return self.seq

    def read(self, timeout=.08):
        try:
            line = self.lines.get(timeout=timeout)
        except queue.Empty:
            return {}
        if line is None:
            raise EOFError(localize("OMP rpc-ui 在轮次结束前关闭了连接"))
        try:
            value = json.loads(line)
        except ValueError:
            return {}
        return value if isinstance(value, dict) else {}

    def cancelled(self):
        return self.cancel.exists() or routing.attempt_cancelled(self.job["id"], self.job["attempt_id"])

    def startup(self, command, timeout=60, **params):
        rid = self.call(command, **params)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.cancelled():
                raise self.worker.Cancelled()
            msg = self.read()
            if not msg:
                continue
            if msg.get("type") == "response" and msg.get("id") == rid:
                if not msg.get("success", True):
                    raise RpcError(command, msg.get("error") or "request failed", msg.get("code"))
                data = msg.get("data")
                return data if isinstance(data, dict) else {}
            self.early.append(msg)
        raise TimeoutError(localize("{0} 超时", command))

    # -- persistence -------------------------------------------------------

    def persist(self, **fields):
        self.trace.update(fields)
        self.entry.update(fields)
        if self.session and self.trace.get("session_id") != self.session:
            self.worker.publish_session(self.job, self.trace, self.session)
            self.entry.update(session_id=self.session, native_session_id=self.session)
        else:
            self.worker.save(self.job, self.trace)
        dispatch_log.publish(self.path, self.entry)

    def flush(self, *, force=False):
        now = time.monotonic()
        if self.dirty and (force or now >= self.next_flush):
            self.worker.save(self.job, self.trace)
            self.dirty = False
            self.next_flush = now + .6

    def update_event(self, key, stamp, **fields):
        events = self.trace["events"]
        index = self.commentary.get(key)
        if index is None or index >= len(events):
            self.commentary[key] = len(events)
            events.append(dict(ts="", started_ms=stamp, **fields))
        else:
            self.worker.edit_event(events, index).update(fields)

    # -- questions ---------------------------------------------------------

    def ask(self, questions, kind, key, rpc_id, route="live_rpc"):
        source = RPC_APPROVAL_SOURCE if kind == "approval" else RPC_QUESTION_SOURCE
        row = routing.record_question(self.job["conversation"], self.job["id"],
            attempt_id=self.job["attempt_id"], kind=kind, source=source, source_event_key=key,
            reply_route=route, payload={"questions": questions, "omp_request_id": rpc_id,
                                        "omp_transport": TRANSPORT_KIND},
            native_session_id=self.session, native_turn_id=self.trace.get("native_turn_id"),
            native_item_id=rpc_id, rpc_id=rpc_id, is_blocking=True)
        return row["question_id"]

    def reject_ui(self, rpc_id, question_id, reason):
        self.send({"type": "extension_ui_response", "id": rpc_id, "cancelled": True})
        self.ui.pop(question_id, None)
        self.ui_by_rpc.pop(rpc_id, None)
        if question_id:
            routing.resolve_native_question(self.job["id"], self.job["attempt_id"], question_id, reason)

    def reject_all(self, reason):
        self.answer_pending(resolve=reason)

    def answer_pending(self, *, resolve=None):
        """Dismiss every open omp dialog; `resolve` also closes its Monitor question.

        A completed turn keeps its questions open with `reply_route='continue_session'`
        so a late answer still starts a continuation, so it dismisses the native dialog
        without failing the Monitor question.
        """
        for rpc_id, question_id, _responder, _questions in list(self.ui.values()):
            self.send({"type": "extension_ui_response", "id": rpc_id, "cancelled": True})
            if resolve is not None:
                routing.resolve_native_question(self.job["id"], self.job["attempt_id"], question_id, resolve)
        self.ui.clear()
        self.ui_by_rpc.clear()

    def ui_request(self, msg):
        """One extension UI request, projected onto a Monitor question card."""
        rpc_id = msg.get("id")
        method = msg.get("method")
        if not isinstance(rpc_id, str) or not isinstance(method, str):
            return
        if method == "cancel":
            question_id = self.ui_by_rpc.pop(msg.get("targetId") or "", None)
            if question_id:
                pending = self.ui.pop(question_id, None)
                routing.resolve_native_question(self.job["id"], self.job["attempt_id"], question_id,
                                                localize("OMP 已关闭该对话框"))
            return
        if method not in ("select", "confirm", "input", "editor", "ask", "form"):
            # notify / setStatus / setWidget / setTitle / set_editor_text / open_url
            # are one-way host notifications and need no answer.
            return
        builder = {"select": self.select_form, "confirm": self.confirm_form, "input": self.input_form,
                   "editor": self.input_form, "ask": self.ask_form, "form": self.form_form}[method]
        questions, kind, responder = builder(msg)
        if not questions:
            self.send({"type": "extension_ui_response", "id": rpc_id, "cancelled": True})
            return
        if self.stop_deadline:
            self.send({"type": "extension_ui_response", "id": rpc_id, "cancelled": True})
            return
        key = "ui:" + json.dumps(rpc_id)
        question_id = self.ask(questions, kind, key, rpc_id)
        self.ui[question_id] = (rpc_id, question_id, responder, questions)
        self.ui_by_rpc[rpc_id] = question_id

    def select_form(self, msg):
        options = [option for option in msg.get("options") or [] if isinstance(option, str)]
        details = msg.get("optionDetails") if isinstance(msg.get("optionDetails"), list) else []
        title = msg.get("title") or ""

        def respond(values):
            chosen = (values.get("value") or [""])[0]
            return {"type": "extension_ui_response", "id": msg["id"], "value": chosen}

        rendered = []
        for index, label in enumerate(options):
            description = ""
            if index < len(details) and isinstance(details[index], dict):
                description = details[index].get("description") or ""
            rendered.append({"label": label, "description": description if isinstance(description, str) else ""})
        question = {"id": "value", "header": title[:160], "question": title or localize("OMP 需要你的选择"),
                    "options": rendered, "allow_free_text": True}
        if isinstance(msg.get("initialIndex"), int) and 0 <= msg["initialIndex"] < len(rendered):
            question["recommended"] = rendered[msg["initialIndex"]]["label"]
        return [question], "user_input", respond

    def confirm_form(self, msg):
        title = msg.get("title") or ""
        message = msg.get("message") or title

        def respond(values):
            from interaction_io import approval_decision
            decision = approval_decision(values)
            return {"type": "extension_ui_response", "id": msg["id"], "confirmed": decision == "accept"}

        lines = [title] if title and title != message else []
        lines.append(message)
        if reason := msg.get("reason"):
            lines.append(localize("原因：{0}", reason))
        if command := msg.get("command"):
            lines.append(localize("命令：{0}", command))
        question = {"id": "decision", "header": title[:160] or localize("OMP 原生审批"),
                    "question": "\n".join(line for line in lines if line),
                    "approval_label_lines": [],
                    "options": [{"label": label, "description": ""} for label in APPROVAL_OPTIONS]}
        return [question], "approval", respond

    def input_form(self, msg):
        title = msg.get("title") or msg.get("placeholder") or localize("OMP 需要一段输入")

        def respond(values):
            return {"type": "extension_ui_response", "id": msg["id"], "value": (values.get("value") or [""])[0]}

        question = {"id": "value", "header": title[:160], "question": title, "options": [], "allow_free_text": True}
        if isinstance(msg.get("prefill"), str) and msg["prefill"]:
            question["recommended"] = msg["prefill"]
        return [question], "user_input", respond

    def ask_form(self, msg):
        raw = [item for item in msg.get("questions") or [] if isinstance(item, dict)]
        questions = []
        for index, item in enumerate(raw):
            options = [{"label": option.get("label", ""), "description": option.get("description") or ""}
                       for option in item.get("options") or [] if isinstance(option, dict) and option.get("label")]
            question = {"id": str(item.get("id") or index + 1), "header": item.get("header") or "",
                        "question": item.get("question") or item.get("header") or "", "options": options,
                        "allow_free_text": True}
            if item.get("multi"):
                question["multiSelect"] = True
            if isinstance(item.get("recommended"), int) and 0 <= item["recommended"] < len(options):
                question["recommended"] = options[item["recommended"]]["label"]
            questions.append(question)

        def respond(values):
            answers = []
            for question in questions:
                chosen = list(values.get(question["id"]) or [])
                labels = {option["label"] for option in question["options"]}
                selected = [value for value in chosen if value in labels]
                custom = [value for value in chosen if value not in labels]
                answer = {"id": question["id"], "selectedOptions": selected}
                if custom:
                    answer["customInput"] = "\n".join(custom)
                answers.append(answer)
            return {"type": "extension_ui_response", "id": msg["id"], "answers": answers}

        return questions, "user_input", respond

    def form_form(self, msg):
        questions = form_questions(msg.get("html"))

        def respond(values):
            data = {}
            for question in questions:
                chosen = list(values.get(question["id"]) or [])
                if question.get("multiSelect"):
                    data[question["id"]] = chosen
                elif chosen:
                    data[question["id"]] = chosen[0]
            return {"type": "extension_ui_response", "id": msg["id"], "data": data}

        return questions, "user_input", respond

    def poll_reply(self):
        if not self.ui or self.end:
            return
        reply = routing.claim_pending_reply(self.job["id"], self.job["attempt_id"])
        if not reply:
            return
        question_id = reply["question_id"]
        pending = self.ui.pop(question_id, None)
        if pending is None:
            return
        rpc_id, _question_id, responder, questions = pending
        self.ui_by_rpc.pop(rpc_id, None)
        try:
            values = answer_values(questions, reply["answers"])
            self.send(responder(values))
        except (ValueError, KeyError, TypeError) as exc:
            routing.resolve_native_question(self.job["id"], self.job["attempt_id"], question_id, str(exc))
            return
        routing.mark_reply_delivered(reply["reply_id"])

    # -- steering ----------------------------------------------------------

    def poll_steer(self):
        if self.stop_deadline:
            return
        steer = routing.claim_pending_steer(self.job["id"], self.job["attempt_id"])
        if not steer:
            return
        if self.end:
            self.finish_steer(steer)
            return
        command = "follow_up" if steer["delivery_mode"] == "followup" else "steer"
        rid = self.call(command, message=steer["message"])
        self.pending[rid] = ("steer", steer)

    def finish_steer(self, steer):
        """A steer that arrived after the run yielded: continue or fail per its policy."""
        if self.end not in ("aborted", "failed") and steer["fallback"] == "continue":
            try:
                routing.mark_steer_fallback_continue(steer["steer_id"])
            except (ValueError, OSError) as exc:
                routing.mark_steer_failed(steer["steer_id"], str(exc))
        else:
            routing.mark_steer_failed(steer["steer_id"], localize("任务已结束，插队指令未送达"))

    def steer_delivered(self, steer, command):
        routing.mark_steer_delivered(steer["steer_id"])
        preview = steer["message"].strip().replace("\n", " ")[:180]
        label = localize("插队指令已送达：{0}", preview) if command == "steer" else localize("后续指令已排队：{0}", preview)
        self.trace["events"].append(dict(kind="commentary", ts="", text=label))
        self.trace["last_event_ms"] = routing.now_ms()
        self.dirty = True
        self.flush(force=True)

    # -- session events ----------------------------------------------------

    def start_tool(self, msg, stamp):
        call_id = msg.get("toolCallId")
        if not isinstance(call_id, str) or not call_id:
            return
        tool = str(msg.get("toolName") or "tool")
        args = msg.get("args") if isinstance(msg.get("args"), dict) else {}
        self.items[call_id] = args
        self.trace["events"].append(dict(kind="command", call_id=call_id, tool=tool,
            cmd=tool_summary(tool, args), is_shell=tool == "bash", started_ms=stamp, phase="waiting",
            ts="", exit_code=None, duration_s=None, output=""))

    def update_tool(self, msg, stamp):
        call_id = msg.get("toolCallId")
        events = self.trace["events"]
        event = next((self.worker.edit_event(events, i) for i in range(len(events) - 1, -1, -1)
                      if events[i].get("call_id") == call_id and events[i].get("phase") == "waiting"), None)
        if event is None:
            return
        output = result_text(msg.get("partialResult") or msg.get("update"))
        if output:
            event["output"] = output[:4000] + ("\n... (truncated)" if len(output) > 4000 else "")
        self.trace["last_event_ms"] = stamp

    def end_tool(self, msg, stamp):
        call_id = msg.get("toolCallId")
        tool = str(msg.get("toolName") or "tool")
        args = self.items.pop(call_id, {})
        events = self.trace["events"]
        event = next((self.worker.edit_event(events, i) for i in range(len(events) - 1, -1, -1)
                      if events[i].get("call_id") == call_id and events[i].get("phase") == "waiting"), None)
        output = result_text(msg.get("result"))
        failed = bool(msg.get("isError"))
        if event is not None:
            event.update(output=output or (msg.get("error") or ""), exit_code=exit_code(output),
                         phase="error" if failed else "returned",
                         duration_s=round((stamp - event["started_ms"]) / 1000, 1))
        if not failed:
            changes = file_changes(tool, args, self.trace.get("workdir"))
            if changes:
                self.trace["events"].append({"kind": "file_change", "ts": "", "changes": changes})
                self.trace.setdefault("files", []).extend({"path": row["path"], "kind": row["kind"]} for row in changes)
        self.trace["last_event_ms"] = stamp

    def assistant_text(self, msg, stamp):
        """Publish streamed assistant prose, and keep the newest text as the answer."""
        message = msg.get("message")
        if not isinstance(message, dict) or message.get("role") != "assistant":
            return
        text = message_text(message)
        if not text.strip():
            return
        # One card per assistant message. messageId is not guaranteed, and a key that
        # moved with the event count would append a duplicate card on every delta.
        if self.message_key is None:
            self.message_key = str(msg.get("messageId") or message.get("responseId")
                                   or f"message-{self.message_seq}")
        self.update_event(self.message_key, stamp, kind="commentary", text=text)
        self.final_text = text
        self.trace["last_event_ms"] = stamp

    def finish_text(self):
        """Pin the last assistant prose as the final message, dropping its duplicate card."""
        text = self.final_text
        if not text and self.prompt_result is not None:
            text = self.prompt_result.get("finalText") or ""
        if not text:
            return
        self.trace["final_message"] = text
        events = self.trace["events"]
        for index in range(len(events) - 1, -1, -1):
            if events[index].get("kind") == "commentary" and events[index].get("text") == text:
                # Reclassify the streamed prose card instead of showing it twice.
                self.worker.edit_event(events, index)["kind"] = "final_message"
                break
        self.detect_final(text)

    def detect_final(self, text):
        question = detect_text_question(text)
        if not question:
            return
        key = "text:" + hashlib.sha256(text.encode("utf-8", "replace")).hexdigest()[:32]
        if key in self.asked:
            return
        self.asked.add(key)
        self.ask([question], "text_question", key, key, route="continue_session")

    def session_event(self, msg, stamp):
        kind = msg.get("type")
        if kind == "agent_start":
            self.trace["last_event_ms"] = stamp
        elif kind == "tool_execution_start":
            self.start_tool(msg, stamp)
        elif kind in ("tool_execution_update", "tool_stream_update"):
            self.update_tool(msg, stamp)
        elif kind == "tool_execution_end":
            self.end_tool(msg, stamp)
        elif kind in ("message_start", "message_update", "message_end"):
            if kind == "message_start":
                # A new assistant message owns the final text from here on.
                self.message_seq += 1
                self.message_key = None
                self.final_text = ""
            self.assistant_text(msg, stamp)
        elif kind == "agent_end":
            messages = msg.get("messages")
            if isinstance(messages, list):
                for message in reversed(messages):
                    if isinstance(message, dict) and message.get("role") == "assistant":
                        text = message_text(message)
                        if text.strip():
                            self.final_text = text
                            break
            self.trace["last_event_ms"] = stamp
        elif kind == "turn_end":
            self.trace["last_event_ms"] = stamp
        elif kind == "notice":
            message = msg.get("message")
            if isinstance(message, str) and message.strip():
                self.trace["events"].append(dict(kind="commentary", ts="", text=message))
                self.trace["last_event_ms"] = stamp
        elif kind == "model_changed":
            model = msg.get("model")
            if isinstance(model, dict):
                self.trace["model"] = model.get("id") or model.get("name") or self.trace.get("model", "")
                self.trace["model_display"] = model.get("name") or self.trace.get("model_display", "")
        elif kind == "thinking_level_changed":
            resolved = msg.get("resolved") or msg.get("level")
            if isinstance(resolved, str) and resolved:
                self.trace["effort"] = resolved
        elif kind == "extension_error":
            error = msg.get("error")
            if isinstance(error, str) and error.strip():
                self.trace["events"].append(dict(kind="commentary", ts="", text=error))
                self.trace["last_event_ms"] = stamp
        elif kind == "rpc_frame_error":
            error = msg.get("error")
            if isinstance(error, str) and error.strip():
                self.trace["events"].append(dict(kind="commentary", ts="",
                    text=localize("OMP 丢弃了一个超出传输上限的事件（{0}）", error)))
                self.trace["last_event_ms"] = stamp

    def handle(self, msg):
        stamp = routing.now_ms()
        kind = msg.get("type")
        if kind == "response":
            if msg.get("id") == self.prompt_id:
                # The `prompt` acknowledgement is the earliest proof the task text
                # reached omp's session, so a forwarded answer is no longer uncertain.
                if msg.get("success", True):
                    self.trace["_ack_forwarded"] = True
                else:
                    self.trace["events"].append(dict(kind="commentary", ts="",
                        text=str(msg.get("error") or localize("OMP 拒绝了本轮任务"))))
                    self.end = "failed"
                    self.finish_deadline = time.monotonic() + 1
                self.dirty = True
                return
            pending = self.pending.pop(msg.get("id"), None)
            if pending is None:
                return
            what, row = pending
            if what != "steer":
                return
            if msg.get("success", True):
                self.steer_delivered(row, msg.get("command") or "steer")
                return
            # omp queues a steering message without a running turn, so the worker decides
            # here: a refusal without a live turn falls back to the steer's policy.
            reason = str(msg.get("error") or msg.get("code") or "failed")
            if self.end and row["fallback"] == "continue":
                self.finish_steer(row)
            else:
                routing.mark_steer_failed(row["steer_id"], reason)
            return
        if kind == "extension_ui_request":
            self.ui_request(msg)
            return
        if kind == "prompt_result":
            if msg.get("id") != self.prompt_id:
                return
            self.prompt_result = msg
            status = msg.get("status")
            self.end = {"completed": "completed", "aborted": "aborted"}.get(status, "failed")
            error = msg.get("error")
            if isinstance(error, dict) and isinstance(error.get("message"), str):
                self.trace["events"].append(dict(kind="commentary", ts="", text=error["message"]))
            self.finish_text()
            self.finish_deadline = time.monotonic() + 3
            routing.close_open_questions_for_attempt(self.job["id"], self.job["attempt_id"], keep_text_for_continue=True)
            return
        if kind == "session_settled":
            return
        if kind == "extension_ui_response":
            # A host reply omp echoed back; nothing to answer.
            return
        self.session_event(msg, stamp)
        self.dirty = True
        self.flush(force=kind not in ("message_update", "tool_stream_update", "tool_execution_update"))

    # -- statistics --------------------------------------------------------

    def collect_stats(self):
        """Record the real model, token usage and spend once the prompt settled."""
        try:
            stats = self.startup("get_session_stats", timeout=15)
        except (RpcError, TimeoutError, EOFError, OSError, self.worker.Cancelled):
            stats = None
        if stats:
            tokens = stats.get("tokens")
            if isinstance(tokens, dict):
                total = tokens.get("total")
                if not isinstance(total, int):
                    total = sum(tokens.get(key, 0) for key in ("input", "output", "cacheRead", "cacheWrite")
                                if isinstance(tokens.get(key), int))
                self.trace["tokens"] = {"scope": "session", "input": tokens.get("input", 0),
                                        "cached": tokens.get("cacheRead", 0), "output": tokens.get("output", 0),
                                        "reasoning": tokens.get("reasoning", 0), "total": total}
            if isinstance(stats.get("cost"), (int, float)) and not isinstance(stats.get("cost"), bool):
                self.trace["cost"] = stats["cost"]
            if stats.get("sessionFile"):
                self.trace["native_rollout_path"] = stats["sessionFile"]
        try:
            state = self.startup("get_state", timeout=15)
        except (RpcError, TimeoutError, EOFError, OSError, self.worker.Cancelled):
            state = None
        if state:
            model = state.get("model")
            if isinstance(model, dict):
                self.trace["model"] = model.get("id") or model.get("name") or self.trace.get("model", "")
                self.trace["model_display"] = model.get("name") or model.get("id") or ""
            elif isinstance(model, str) and model:
                self.trace["model"] = model
            level = state.get("thinkingLevel") or state.get("configuredThinkingLevel")
            if isinstance(level, str) and level and level != "inherit":
                self.trace["effort"] = level
            if state.get("sessionFile"):
                self.trace["native_rollout_path"] = state["sessionFile"]
        # These two calls read past the main loop, so drain whatever they buffered and
        # dismiss any dialog omp is still waiting on instead of leaving it hung. The
        # Monitor questions stay open so a late answer still continues the session.
        while self.early:
            self.handle(self.early.popleft())
        self.answer_pending()
        self.dirty = True
        self.flush(force=True)

    # -- main loop ---------------------------------------------------------

    def execute(self):
        job = self.job
        self.prepare()
        while not self.end or self.pending:
            now = time.monotonic()
            self.flush()
            if now >= self.next_poll:
                self.next_poll = now + (.12 if (self.ui or self.pending) else .25)
                if not self.stop_deadline and self.cancelled():
                    self.stop_deadline = now + 2
                    self.call("abort")
                    self.reject_all(localize("任务已中止，OMP 原生请求已失效"))
                if not self.stop_deadline:
                    self.poll_reply()
                    self.poll_steer()
            if self.stop_deadline and now >= self.stop_deadline:
                return "aborted"
            if self.finish_deadline and now >= self.finish_deadline:
                break  # An unacknowledged steer stays uncertain.
            try:
                wake = min(self.next_poll, self.next_flush) if self.dirty else self.next_poll
                msg = self.early.popleft() if self.early else self.read(max(0, wake - time.monotonic()))
            except EOFError:
                if self.end:
                    break
                raise
            if msg:
                self.handle(msg)
        return "aborted" if self.stop_deadline else self.end

    def prepare(self):
        """Handshake: ready frame, session identity, policy and the prompt."""
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.cancelled():
                raise self.worker.Cancelled()
            msg = self.read()
            if not msg:
                continue
            if msg.get("type") == "ready":
                break
            self.early.append(msg)
        else:
            raise TimeoutError(localize("OMP 未在启动后发送 ready 帧"))
        state = self.startup("get_state", timeout=60)
        session = state.get("sessionId")
        if not isinstance(session, str) or not routing.is_identity(session):
            raise ValueError(localize("OMP 返回的原生会话 ID 无效"))
        if self.resume_id and routing.is_identity(self.resume_id) and session != self.resume_id:
            # omp resolves a `--resume <path>` to the session stored in that file, so a
            # mismatched id means the resume target was not the requested session.
            raise ValueError(localize("OMP 返回的会话与续跑请求不符"))
        if not self.resume_id:
            # With `autoResume` on, omp attaches the newest session in the directory when
            # no prompt is passed on the command line, which is exactly how this transport
            # starts. Refuse rather than post the task into someone else's conversation.
            count = state.get("messageCount")
            if isinstance(count, int) and not isinstance(count, bool) and count > 0:
                raise ValueError(localize(
                    "OMP 在该目录自动恢复了已有会话（{0} 条消息），本单不是续跑。请在 OMP 中关闭 autoResume 后重试。", count))
        self.session = session
        self.session_file = state.get("sessionFile")
        model = state.get("model")
        if isinstance(model, dict):
            self.trace["model"] = model.get("id") or model.get("name") or ""
            self.trace["model_display"] = model.get("name") or ""
        level = state.get("thinkingLevel") or state.get("configuredThinkingLevel")
        if isinstance(level, str) and level and level != "inherit":
            self.trace["effort"] = level
        self.persist(native_rollout_path=self.session_file if isinstance(self.session_file, str) else None,
                     sending_prompt=True)
        try:
            self.startup("set_ask_dialog", enabled=True, timeout=20)
        except (RpcError, TimeoutError, OSError):
            pass  # Older omp builds always send `ask`; the prompt still works.
        try:
            self.prompt_id = self.call("prompt", message=self.job["prompt"])
        except (BrokenPipeError, OSError) as exc:
            raise ValueError(localize("OMP 无法接收任务：{0}", exc)) from exc
        self.dirty = True
        self.flush(force=True)


def shutdown(child, grace):
    try:
        child.stdin.close()
    except (BrokenPipeError, OSError):
        pass
    if os.name == "nt":
        try:
            child.wait(timeout=grace)
            return
        except subprocess.TimeoutExpired:
            pass
        dsh_control.kill_windows_tree(child)
        child.wait()
    else:
        with dsh_control.exit_probe(child.pid) as exited:
            deadline = time.monotonic() + grace
            while not exited() and time.monotonic() < deadline:
                time.sleep(.03)
            dsh_control.kill_posix_group(child)


def diagnostic(stderr_path):
    if not stderr_path:
        return ""
    try:
        with open(stderr_path, "rb") as stream:
            stream.seek(max(0, os.fstat(stream.fileno()).st_size - 4000))
            return stream.read().decode("utf-8", "replace").strip()
    except OSError:
        return ""


def run(job, trace, diagnostics, worker):
    cli = routing.executable("omp")
    if not cli:
        raise ValueError(localize("找不到 OMP 启动程序"))
    path = dispatch_log.log_path()
    allow_subagents = job["omp_allow_subagents"] if "omp_allow_subagents" in job.keys() else 1
    overlay_source = overlay_text(job["mode"], allow_subagents != 0)
    entry = dict(dispatch_id=job["id"], attempt_id=job["attempt_id"], session_id=job["resume"],
                 run_host=socket.gethostname(), run_token=uuid.uuid4().hex, launcher_pid=os.getpid(),
                 direction="ag_to_omp", status="running", effort=job["effort"],
                 model=job["omp_model"] if "omp_model" in job.keys() else None,
                 target_root=job["cwd"], mode=job["mode"], sandbox=routing.dispatch_sandbox(job["mode"]),
                 transport_kind=TRANSPORT_KIND, started_at=dispatch_log.stamp(), prompt_preview=job["prompt"][:4000])
    lease = dispatch_log.lease_path(path, entry)
    lease.parent.mkdir(parents=True, exist_ok=True)
    cancel = lease.with_suffix(".cancel")
    trace["transport_kind"] = TRANSPORT_KIND
    status = "failed"
    stderr_path = None
    try:
        with dispatch_log.locked(lease):
            dispatch_log.publish(path, entry, first=True)
            with tempfile.TemporaryDirectory(prefix="omp-overlay-") as folder:
                overlay = None
                if overlay_source:
                    overlay_path = pathlib.Path(folder) / "monitor-overlay.yml"
                    overlay_path.write_text(overlay_source, encoding="utf-8")
                    overlay = str(overlay_path)
                resume_id = job["resume"] or ""
                resume = resume_argument(job, routing.native_rollout_path(job["conversation"], "omp", resume_id))
                command = launch_command(cli, job, overlay, resume)
                handle = tempfile.NamedTemporaryFile(prefix="omp-stderr-", delete=False)
                stderr_path = handle.name
                handle.close()
                worker.save(job, trace)
                if cancel.exists() or routing.attempt_cancelled(job["id"], job["attempt_id"]):
                    raise worker.Cancelled()
                with open(stderr_path, "ab") as stderr:
                    with subprocess.Popen(command, cwd=job["cwd"], env=routing.codex_environment(),
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=stderr,
                            encoding="utf-8", errors="replace", start_new_session=os.name != "nt",
                            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0)) as child:
                        entry["supervisor_pid" if os.name == "nt" else "cli_pid"] = child.pid
                        turn = Turn(child, job, trace, entry, path, cancel, worker, resume_id)
                        try:
                            with routing.worker_database():
                                status = turn.execute()
                        except (RpcError, ValueError) as exc:
                            message = str(exc)
                            if OCCUPIED.search(message):
                                raise ValueError(localize(
                                    "OMP 会话正被另一个进程占用（可能是 OMP 终端或另一个派单），"
                                    "请先关闭占用它的会话后重试续跑。")) from exc
                            raise
                        finally:
                            if turn.stop_deadline or cancel.exists():
                                status = "aborted"
                            # Ask for the real model, usage and spend while stdin is
                            # still open; a cancelled attempt must not linger here.
                            if status in ("completed", "failed") and not turn.cancelled():
                                turn.collect_stats()
                                if status == "failed":
                                    detail = diagnostic(stderr_path)
                                    if detail:
                                        seen = {e.get("text", "").strip() for e in trace["events"]
                                                if e.get("kind") == "commentary"}
                                        if detail not in seen:
                                            trace["events"].append(dict(kind="commentary", ts="", text=detail))
                            grace = max(0, turn.stop_deadline - time.monotonic()) if turn.stop_deadline else 3
                            shutdown(child, grace)
                            entry["process_exit_code"] = child.returncode
    except (EOFError, BrokenPipeError, worker.Cancelled):
        if cancel.exists() or routing.attempt_cancelled(job["id"], job["attempt_id"]):
            status = "aborted"
        else:
            raise
    finally:
        if stderr_path:
            pathlib.Path(stderr_path).unlink(missing_ok=True)
        entry.update(status=status, ended_at=dispatch_log.stamp(),
                     exit_code={"completed": 0, "aborted": 130, "failed": 1}[status])
        dispatch_log.publish(path, entry)
        routing.close_open_questions_for_attempt(job["id"], job["attempt_id"], keep_text_for_continue=True)
        dispatch_log.cleanup_marker(cancel)
        dispatch_log.cleanup_marker(lease)
    return status
