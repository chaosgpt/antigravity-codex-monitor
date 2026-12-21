---
name: sync-upstream
description: End-to-end workflow to check, merge, verify, locally install, and push upstream Antigravity Codex Monitor updates while keeping the custom OMP executor, DSH desktop providers, and custom_fork guards bug-free. Use when the user asks to check or upgrade upstream Monitor updates ("检查上游更新", "升级上游", "同步上游", "合并 upstream", "更新插件上游").
---

# Sync Upstream Monitor (Preserve OMP & Custom Fork)

## Delivery Contract

- If the user only asks to **check** updates, run `git fetch upstream --tags` and report version diff + overlapping files without modifying the working tree.
- Once the user asks to **upgrade / merge / sync upstream**, execute the **entire workflow end-to-end in one pass** (merge → OMP audit → UI rebuild → verification → commit on `custom/main` → local plugin install & verify → push `origin/main`, `origin/custom/main`, and release tag). Do not pause mid-way to ask about installing or pushing unless a real conflict, test failure, or force-push decision blocks safe completion.

## Step-by-Step Workflow

### 1. Fetch and Inspect
1. Ensure clean working tree on `custom/main`.
2. Fetch `upstream` and `origin`:
   ```bash
   git fetch upstream --tags && git fetch origin --tags
   git log --oneline main..upstream/main
   ```
3. Preview conflicts without touching the worktree:
   ```bash
   git merge-tree --write-tree --name-only custom/main upstream/main
   ```

### 2. Merge and Resolve Conflicts
Run:
```bash
git merge --no-commit --no-ff upstream/main
```

Never hand-edit `plugin/ui/app.html` — always regenerate it via `npm run build` in `ui-src/`.

### 3. Mandatory OMP & Custom Fork Semantic Audit
Even when `git merge` auto-merges cleanly, check every upstream change against this checklist:

1. **Manifests** (`.codex-plugin/plugin.json`, `plugin/plugin.json`):
   - Bump `version` to upstream release while preserving OMP descriptions and capabilities.
2. **Update Guard & Integrity** (`plugin/updates.py`):
   - Keep `custom_fork=True` in both `runtime_state()` and `local_state()`, and keep `MonitorUpdates.install()` raising `ValueError(localize(FORK_INSTALL_DISABLED))` so official zip packages cannot overwrite OMP.
   - Keep any new stdlib imports required by upstream (e.g., `import sys`).
   - Verify `RUNTIME_FILES` includes `omp_rpc_server.py`, `dsh_desktop_providers.py`, and every new runtime file under `plugin/`.
3. **MCP Dispatch & Deduplication** (`plugin/server.py`, `plugin/mcp_handoff.py`):
   - Confirm `continue_monitor_dispatch` auto-ID hashing and parameter forwarding include `omp_model` and `omp_allow_subagents`.
   - Confirm any new write-tool sets or route hooks cover OMP tools.
4. **Native Deletion** (`plugin/conversation_delete.py`):
   - Preserve `delete_omp`, `recorded_omp_session`, and `EXECUTOR_DELETERS`.
   - Keep `delete_native(executor, native, ...)` compatible with new upstream arguments (such as `dsh` `snapshot`).
5. **Schema & Routing** (`plugin/routing.py`):
   - Keep `migrate_existing_database` checking `not _schema_ready(db)` (covers `OMP_SCHEMA_VERSION`) alongside upstream `timeout` handling.
   - Grep `git diff main..upstream/main` for hardcoded `("codex", "dsh")` or `['codex', 'dsh']` enumerations and verify whether `omp` must be included.
6. **Frontend UI** (`ui-src/app.ts`, `ui-src/updates.ts`, `ui-src/en.json`, `plugin/messages.en.json`):
   - Preserve `availableExecutors()`, `executorMeta(s.executor).miniSvg`, `forkOffer` banner, and OMP i18n keys while adopting upstream `panelConversation()`, `rowKey()`, and `runtime_error` states.

### 4. Rebuild UI and Run Fast Verification
Run the bundled script (auto-selects Monitor's venv Python with `sqlite3`+`mcp`, wraps macOS Google Chrome with `--use-mock-keychain` to avoid SIGTRAP and Keychain prompts, isolates `CODEX_HOME` while keeping real `HOME`, rebuilds `plugin/ui/app.html`, runs OMP + release gates + all 10 headless Chromium UI test modules, and runs temp-dir `install.py install/verify/uninstall`):

```bash
.agents/skills/sync-upstream/scripts/verify_upgrade.sh
```

> **Known environment notes (do not waste time debugging unless newly regressed):**
> - Do **not** use `/opt/homebrew/bin/python3` if its `sqlite3` dylib is broken; the script uses `$HOME/.local/share/antigravity-monitor/venv/bin/python`.
> - On macOS, never symlink directly to `Google Chrome.app/Contents/MacOS/Google Chrome` (causes `SIGTRAP`) and never override `HOME` when launching Chrome (triggers macOS Keychain reset prompts); always use an `exec ... --use-mock-keychain "$@"` wrapper script and isolate only `CODEX_HOME` (handled by `verify_upgrade.sh`).
> - If running the full `unittest discover` suite, `test_update_recovery` has 2 cases calling `manager.install(...)` that intentionally hit `FORK_INSTALL_DISABLED`, and local `dsh 0.1.0-rc.6` may fail legacy `--profile`-less DSH CLI tests unrelated to OMP.

### 5. Commit, Install Locally, and Push Fork
1. Stage all resolved files (including rebuilt `plugin/ui/app.html`) and commit on `custom/main`:
   ```bash
   git commit -m "chore: merge upstream v<X.Y.Z> preserving OMP executor and custom fork guards"
   ```
2. Install to the local Antigravity plugin directory and verify runtime health:
   ```bash
   PY="$HOME/.local/share/antigravity-monitor/venv/bin/python"
   "$PY" install.py install --force && "$PY" install.py verify --panel-only
   "$PY" -c 'import sys; from pathlib import Path; r=Path.home()/".gemini/config/plugins/antigravity-codex-monitor"; sys.path.insert(0,str(r)); import updates; assert updates.missing_runtime(r)=="", updates.missing_runtime(r); s=updates.MonitorUpdates(r).local_state(); assert s.get("custom_fork") is True and not s.get("runtime_error"), s; print("LOCAL_OK", s["installed_version"], s["installed_build"])'
   ```
3. Fast-forward `main` and push `origin` (never force-push old branches):
   ```bash
   git merge-base --is-ancestor origin/main main && git merge-base --is-ancestor main upstream/main
   git branch -f main upstream/main
   git branch --set-upstream-to=origin/main main
   git push origin main
   git push origin custom/main
   git push origin "refs/tags/v<X.Y.Z>"
   ```

### 6. Concise User Handoff
Report in plain Chinese:
- Merged version and key OMP fixes (if any)
- Verification summary (tests + local install version/build)
- Remind the user to **quit and reopen Antigravity** (and restart DSH Desktop if prompted) so the new version takes effect.
