#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/../../../.." && pwd)"
cd "$ROOT"

# 1. Pick a working Python with sqlite3 and mcp (prefer Monitor's installed venv).
PY="${MONITOR_PYTHON:-$HOME/.local/share/antigravity-monitor/venv/bin/python}"
if [ ! -x "$PY" ] || ! "$PY" -c 'import sqlite3, mcp' >/dev/null 2>&1; then
  PY="$(command -v python3)"
  if ! "$PY" -c 'import sqlite3, mcp' >/dev/null 2>&1; then
    echo "ERROR: No Python with sqlite3 and mcp found. Set MONITOR_PYTHON." >&2
    exit 1
  fi
fi
echo "==> Using Python: $PY"

# 2. Rebuild UI bundle and verify no conflict markers remain.
if git grep -n -E '^(<<<<<<<|=======|>>>>>>>)' -- . ':!plugin/ui/app.html' >/dev/null 2>&1; then
  echo "ERROR: Unresolved conflict markers found in source files." >&2
  git grep -n -E '^(<<<<<<<|=======|>>>>>>>)' -- . ':!plugin/ui/app.html'
  exit 1
fi
if [ ! -d ui-src/node_modules ]; then
  (cd ui-src && npm ci --no-audit --no-fund)
fi
(cd ui-src && npm run build)

# 3. Verify RUNTIME_FILES covers all actual plugin runtime files.
"$PY" - <<'EOF'
import pathlib, re, sys
text = pathlib.Path("plugin/updates.py").read_text(encoding="utf-8")
m = re.search(r'RUNTIME_FILES = """(.*?)"""', text, re.S)
if not m:
    sys.exit("ERROR: RUNTIME_FILES not found in plugin/updates.py")
listed = set(m.group(1).split())
root = pathlib.Path("plugin")
actual = set()
for folder, suffixes in (
    (root, (".py", ".yml")),
    (root / "_yaml", (".py",)),
    (root / "ui", (".html",)),
    (root / "scripts", (".py", ".sh", ".ps1", ".mjs", ".js")),
    (root / "scripts/monitor-view", (".json", ".mjs", ".js")),
    (root / "sidecars/followup", (".json",)),
):
    for p in folder.iterdir():
        if p.is_file() and (p.suffix in suffixes or p.name in ("messages.en.json", "hooks.json")):
            actual.add(p.relative_to(root).as_posix())
missing = sorted(actual - listed)
extra = sorted(listed - actual)
if missing or extra:
    print(f"ERROR: RUNTIME_FILES mismatch. missing={missing} extra={extra}", file=sys.stderr)
    sys.exit(1)
print(f"==> RUNTIME_FILES verified ({len(listed)} files)")
EOF

# 4. Prepare headless Chrome wrapper on macOS (avoids .app bundle SIGTRAP and Keychain prompts).
TMPDIR_WORK="$(mktemp -d)"
trap 'rm -rf "$TMPDIR_WORK"' EXIT
EXTRA_PATH=""
if ! command -v google-chrome >/dev/null 2>&1 && ! command -v chromium >/dev/null 2>&1; then
  MAC_CHROME="/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
  if [ -x "$MAC_CHROME" ]; then
    mkdir -p "$TMPDIR_WORK/bin"
    cat > "$TMPDIR_WORK/bin/google-chrome" <<'WRAP'
#!/bin/sh
exec "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --use-mock-keychain "$@"
WRAP
    chmod +x "$TMPDIR_WORK/bin/google-chrome"
    EXTRA_PATH="$TMPDIR_WORK/bin:"
  fi
fi

# 5. Run core OMP, DSH desktop providers, release gates, and all Chromium UI tests
#    with isolated CODEX_HOME (keep real HOME so macOS Keychain never prompts).
ISO_CODEX="$TMPDIR_WORK/codex"
mkdir -p "$ISO_CODEX"
echo "==> Running OMP, updates, release gates, and headless Chromium UI tests..."
env CODEX_HOME="$ISO_CODEX" PYTHONPATH=tests PYTHONUTF8=1 \
  PATH="${EXTRA_PATH}${PATH}" "$PY" -m unittest \
  test_omp_dispatch \
  test_dsh_desktop_providers \
  test_release_gates \
  test_audit_panel \
  test_cli_updates \
  test_codex_context \
  test_codex_quota \
  test_continue_dispatch \
  test_language \
  test_multitask_ui \
  test_panel_scope \
  test_questions \
  test_updates \
  -q

# 6. Packaged install -> verify --panel-only -> uninstall smoke test.
echo "==> Running temp-dir installer verification..."
TARGET="$TMPDIR_WORK/install-check/monitor"
"$PY" install.py install --target-dir "$TARGET"
"$PY" install.py verify --panel-only --target-dir "$TARGET"
"$PY" install.py uninstall --target-dir "$TARGET"

echo "==> ALL UPGRADE VERIFICATIONS PASSED"
