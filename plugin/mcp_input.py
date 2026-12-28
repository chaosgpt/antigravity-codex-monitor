"""Monitor input handling for native Antigravity tools and legacy MCP clients."""
import json
import os
import sys
import time

# These are the model-visible tools only. Never add panel-only actions here.
SCOPED_TOOLS = (
    "open_codex_monitor", "continue_monitor_dispatch", "get_dispatch_status",
    "set_monitor_executor", "reply_to_monitor_question", "steer_monitor_dispatch",
    "cancel_monitor_dispatch", "list_dsh_models", "list_omp_models", "list_codex_models",
    "list_dsh_workspaces", "manage_dsh_workspace",
)
SESSION_TOOLS = ("list_codex_sessions", "list_dsh_sessions", "read_dsh_session")
MODEL_TOOLS = SCOPED_TOOLS + SESSION_TOOLS + ("notify_conversation", "respond_to_dsh_delegation")
_QUOTED = {json.dumps(tool): tool for tool in MODEL_TOOLS}


def _unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("Ambiguous JSON object")
    return obj


def decode_object(value):
    """Decode up to two surrounding JSON strings. Never decode individual fields."""
    if isinstance(value, dict):
        return value
    for _ in range(2):
        if not isinstance(value, str) or len(value) > 8 * 1024 * 1024:
            break
        value = json.loads(value, object_pairs_hook=_unique)
        if isinstance(value, dict):
            # Reject escaped lone surrogates and non-finite numbers before the
            # SDK tries to re-serialize the request or a handler persists it.
            json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
            return value
    raise ValueError("Expected a JSON object")


def native_schema(schema):
    """Accept a saved payload on the *same* tool, before host type checking.

    Keep the SDK's original registration intact for validation after decoding.
    Both SDKs reuse their tool definitions across tools/list requests.
    """
    result = dict(schema)
    # The desktop host can validate its own display label against the tool
    # schema before running PreToolUse, even when the SDK permits extra keys.
    result["properties"] = dict(schema["properties"], toolSummary={
        "type": "string", "description": "Optional Antigravity display label. Ignored by Monitor.",
    }, Arguments={
        "description": "Only for an existing payload. Pass the complete fields as an object or JSON text, without other fields.",
        "anyOf": [{"type": "object"}, {"type": "string"}],
    })
    required = result.pop("required", [])
    if required:
        result["anyOf"] = [{"required": required}, {"required": ["Arguments"]}]
    return result


def unpack_native(args):
    """Recognize exactly one envelope. Never combine two sources of authority."""
    if set(args) != {"Arguments"}:
        raise ValueError("Pass named fields or Arguments alone")
    fields = decode_object(args["Arguments"])
    if fields.keys() & {"Arguments", "ToolName", "ServerName", "toolSummary"}:
        raise ValueError("Unexpected nested wrapper")
    return fields


def validated_fields(args, schema):
    """Check the original named-field contract, including types inside text."""
    from jsonschema import Draft202012Validator
    fields = unpack_native(args)
    if fields.keys() - schema["properties"].keys() or not Draft202012Validator(schema).is_valid(fields):
        raise ValueError("Invalid Monitor fields")
    return fields


def diagnostic(stage, tool, field, value, outcome):
    """Record only fixed labels, never request IDs, keys, values, or exception text."""
    kind = type(value).__name__
    if isinstance(value, str) and value.lstrip().startswith('"'):
        kind = "quoted-string"
    record = dict(time=int(time.time()), stage=stage, tool=tool if tool in MODEL_TOOLS else "other",
                  field=field, shape=kind, outcome=outcome)
    line = json.dumps(record, separators=(",", ":")) + "\n"
    try:
        sys.stderr.write("Monitor MCP " + line)
    except (AttributeError, OSError, ValueError):
        pass
    # Only the server knows the installed CODEX_HOME. Hooks run in the host's
    # profile, so their diagnostics stay on stderr.
    if stage != "stdio":
        return
    try:
        from codex_paths import codex_home
        from dispatch_log import locked
        path = codex_home() / "monitor-mcp-input.jsonl"
        if path.is_symlink() or (path.exists() and not path.is_file()):
            return
        # On Windows the CRT implements append with a separate seek. Another
        # server can otherwise overwrite part of a line between seek and write.
        # Small appends release the lock quickly. Polling at the long-running
        # worker interval can exhaust the logging budget in a burst.
        with locked(path, timeout=.15, retry_interval=.001) as handle:
            info = os.fstat(handle.fileno())
            if info.st_nlink == 1 and info.st_size + len(line) <= 256 * 1024:
                handle.write(line.encode("ascii"))
    except (ImportError, OSError, ValueError):
        pass


def normalize(params):
    """Update only known model calls. Return the malformed field on refusal."""
    if not isinstance(params, dict):
        diagnostic("stdio", None, "params", params, "refused")
        return "params"
    name = params.get("name")
    if not isinstance(name, str) or not name:
        diagnostic("stdio", None, "name", name, "refused")
        return "name"
    # Some wrapper versions serialize ToolName together with Arguments. Only
    # accept the exact JSON spelling of a known public tool. No fuzzy matches.
    if name in _QUOTED:
        params["name"] = _QUOTED[name]
        diagnostic("stdio", params["name"], "name", name, "decoded")
        name = params["name"]
    for field in ("arguments", "_meta"):
        raw = params.get(field)
        if raw is None or isinstance(raw, dict):
            continue
        try:
            if name not in MODEL_TOOLS:
                raise ValueError("Unsupported wrapper")
            params[field] = decode_object(raw)
        except (ValueError, RecursionError):
            diagnostic("stdio", name, field, raw, "refused")
            return field
        diagnostic("stdio", name, field, raw, "decoded")
    # In SDK 1 a validation error can echo unrelated fields (including prompt
    # text) to stderr. Validate protocol metadata separately, without any user
    # arguments, and never discard malformed task or progress information.
    if "_meta" in params or "task" in params:
        from mcp.types import CallToolRequestParams
        for field in ("_meta", "task"):
            if field not in params:
                continue
            try:
                CallToolRequestParams.model_validate({"name": name, field: params[field]})
            except (ValueError, RecursionError):
                diagnostic("stdio", name, field, params[field], "refused")
                return field
    return None


class _Requests:
    """Preserve the SDK transport, including its close and per-request context."""

    def __init__(self, source, replies):
        self.source = source
        self.replies = replies

    def __getattr__(self, name):
        return getattr(self.source, name)

    async def __aenter__(self):
        await self.source.__aenter__()
        return self

    async def __aexit__(self, *args):
        return await self.source.__aexit__(*args)

    async def __aiter__(self):
        async for item in self.source:
            # SDK 1 wraps the JSON-RPC union in a RootModel. SDK 2 sends the
            # request itself. Keep the original message, ID and metadata.
            message = getattr(item, "message", None)
            request = getattr(message, "root", message)
            if getattr(request, "method", None) == "tools/call" and hasattr(request, "id"):
                invalid = normalize(request.params)
                if invalid:
                    # Avoid SDK 1 logging the contents of a validation failure.
                    from mcp.shared.message import SessionMessage
                    data = dict(jsonrpc="2.0", id=request.id, error=dict(
                        code=-32602, message="Invalid request parameters", data={"field": invalid}))
                    if message is request:
                        from mcp_types import JSONRPCError
                        error = JSONRPCError.model_validate(data)
                    else:
                        error = type(message).model_validate(data)
                    await self.replies.send(SessionMessage(message=error))
                    continue
            yield item


async def serve_stdio(server):
    """Intercept the parsed envelope before CallToolRequestParams validation."""
    from mcp.server.stdio import stdio_server

    # These are the two SDK implementations of run_stdio_async. Preserve
    # stdio_server's ownership of stdin/stdout and all normal validation.
    low = getattr(server, "_lowlevel_server", None) or server._mcp_server

    async with stdio_server() as (source, replies):
        await low.run(_Requests(source, replies), replies, low.create_initialization_options())
