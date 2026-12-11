"""Delta CLI discovery, contract check, JSON command wrappers, and error classification."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import time
from typing import Any, Dict, List, Optional

from . import SUPPORTED_CONTRACT_MAX, SUPPORTED_CONTRACT_MIN


class DeltaError(Exception):
    """Domain error surfaced cleanly as an MCP or CLI error."""


class DeltaCliError(DeltaError):
    """Structured error parsed from `delta --json` output."""

    def __init__(
        self,
        message: str,
        *,
        code: str = "command_failed",
        retryable: bool = False,
        retry_after_ms: Optional[int] = None,
        reason: Optional[str] = None,
        returncode: int = 1,
        raw_stdout: str = "",
        raw_stderr: str = "",
    ) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable
        self.retry_after_ms = retry_after_ms
        self.reason = reason
        self.returncode = returncode
        self.raw_stdout = raw_stdout
        self.raw_stderr = raw_stderr


_IPC_RETRY_MARKERS = (
    "cannot contact delta app",
    "cli protocol handshake",
    "failed to fill whole buffer",
    "connection refused",
    "connection reset by peer",
)


def find_delta_bin() -> str:
    """Locate an executable `delta` CLI binary."""
    candidates = [
        os.environ.get("DELTA_BIN"),
        shutil.which("delta"),
        os.path.expanduser("~/.local/bin/delta"),
        "/opt/homebrew/bin/delta",
        "/usr/local/bin/delta",
    ]
    for candidate in candidates:
        if candidate and os.path.isfile(candidate) and os.access(candidate, os.X_OK):
            return candidate
    raise DeltaError(
        "Delta CLI binary not found. Install delta on PATH (~/.local/bin/delta) "
        "or set DELTA_BIN."
    )


def validate_cwd(cwd: Any) -> Optional[str]:
    """Expand and validate an optional working directory path."""
    if cwd is None or cwd == "":
        return None
    if not isinstance(cwd, str):
        raise DeltaError("'cwd' must be a string path.")
    expanded = os.path.expanduser(cwd)
    if not os.path.isdir(expanded):
        raise DeltaError(f"Working directory does not exist: {cwd}")
    return expanded


def _is_transient_ipc_error(stderr: str, stdout: str) -> bool:
    combined = f"{stderr}\n{stdout}".lower()
    return any(marker in combined for marker in _IPC_RETRY_MARKERS)


def _parse_cli_error(returncode: int, stdout: str, stderr: str) -> DeltaCliError:
    out_text = stdout.strip()
    err_text = stderr.strip()
    code = "command_failed"
    retryable = _is_transient_ipc_error(stderr, stdout)
    retry_after_ms: Optional[int] = None
    reason: Optional[str] = None
    parts: List[str] = []

    if out_text:
        for line in out_text.splitlines():
            line_s = line.strip()
            if not line_s:
                continue
            try:
                parsed = json.loads(line_s)
            except ValueError:
                continue
            if isinstance(parsed, dict) and isinstance(parsed.get("error"), dict):
                err_obj = parsed["error"]
                code = str(err_obj.get("code") or code)
                retryable = bool(err_obj.get("retryable", retryable))
                raw_ram = err_obj.get("retry_after_ms")
                if isinstance(raw_ram, int) and raw_ram >= 0:
                    retry_after_ms = raw_ram
                if err_obj.get("reason") is not None:
                    reason = str(err_obj["reason"])
                msg = err_obj.get("message") or reason or json.dumps(err_obj)
                parts.append(str(msg))
                break

    if not parts and out_text:
        parts.append(out_text[:1000])
    if err_text and err_text not in " ".join(parts):
        parts.append(err_text[:1000])

    detail = " | ".join(parts) if parts else f"exit code {returncode}"
    return DeltaCliError(
        f"delta command failed (exit {returncode}): {detail}",
        code=code,
        retryable=retryable,
        retry_after_ms=retry_after_ms,
        reason=reason,
        returncode=returncode,
        raw_stdout=stdout,
        raw_stderr=stderr,
    )


def run_delta(
    args: List[str],
    *,
    cwd: Optional[str] = None,
    stdin_text: Optional[str] = None,
    timeout: int = 30,
    parse_jsonl: bool = False,
    retry_ipc: bool = True,
) -> Any:
    """Execute `delta --json ...` and parse JSON or JSONL output."""
    delta_bin = find_delta_bin()
    workdir = validate_cwd(cwd)
    cmd = [delta_bin, "--json", *args]
    max_attempts = 4 if retry_ipc else 1
    proc: Optional[subprocess.CompletedProcess[str]] = None

    for attempt in range(max_attempts):
        try:
            proc = subprocess.run(
                cmd,
                input=stdin_text,
                capture_output=True,
                text=True,
                cwd=workdir,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise DeltaCliError(
                f"delta command timed out after {timeout}s.",
                code="timeout",
                retryable=True,
            ) from exc
        except OSError as exc:
            raise DeltaCliError(f"Failed to execute delta CLI: {exc}") from exc

        if proc.returncode == 0:
            break
        disconnected_status = args[:2] == ["thread", "status"] and "disconnected" in (
            proc.stderr + proc.stdout
        ).lower()
        if attempt < max_attempts - 1 and (
            disconnected_status or _is_transient_ipc_error(proc.stderr, proc.stdout)
        ):
            time.sleep(0.5 * (attempt + 1))
            continue
        raise _parse_cli_error(proc.returncode, proc.stdout, proc.stderr)

    assert proc is not None
    raw = proc.stdout.strip()
    if not raw:
        err_note = proc.stderr.strip()
        if err_note and not parse_jsonl:
            raise DeltaCliError(f"delta returned empty JSON output: {err_note}")
        return [] if parse_jsonl else None

    if parse_jsonl:
        items: List[Any] = []
        for line in raw.splitlines():
            line_s = line.strip()
            if not line_s:
                continue
            try:
                items.append(json.loads(line_s))
            except ValueError as exc:
                raise DeltaCliError(
                    f"Failed to parse JSONL line from delta CLI: {exc}. Line: {line_s[:200]}"
                ) from exc
        return items

    try:
        return json.loads(raw)
    except ValueError as exc:
        raise DeltaCliError(
            f"Failed to parse JSON from delta CLI: {exc}. Output prefix: {raw[:500]}"
        ) from exc


def run_delta_raw_stdout(
    args: List[str],
    *,
    cwd: Optional[str] = None,
    stdin_text: Optional[str] = None,
    timeout: int = 30,
) -> str:
    """Run `delta --json ...` and return raw stdout (used for line-matched receipt parsing)."""
    delta_bin = find_delta_bin()
    workdir = validate_cwd(cwd)
    cmd = [delta_bin, "--json", *args]
    try:
        proc = subprocess.run(
            cmd,
            input=stdin_text,
            capture_output=True,
            text=True,
            cwd=workdir,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise DeltaCliError(
            f"delta command timed out after {timeout}s.",
            code="timeout",
            retryable=True,
        ) from exc
    except OSError as exc:
        raise DeltaCliError(f"Failed to execute delta CLI: {exc}") from exc

    if proc.returncode != 0:
        raise _parse_cli_error(proc.returncode, proc.stdout, proc.stderr)
    return proc.stdout


def check_contract(cwd: Optional[str] = None) -> Dict[str, int]:
    """Verify the installed Delta CLI speaks a compatible recording contract."""
    data = run_delta(["thread", "contract"], cwd=cwd, timeout=15, retry_ipc=False)
    if not isinstance(data, dict):
        raise DeltaError(f"Unexpected contract response: {data!r}")
    c_min = data.get("min")
    c_max = data.get("max")
    if not isinstance(c_min, int) or not isinstance(c_max, int):
        raise DeltaError(f"Malformed contract versions: {data!r}")
    if c_max < SUPPORTED_CONTRACT_MIN:
        raise DeltaError(
            f"Delta CLI contract max ({c_max}) is older than required ({SUPPORTED_CONTRACT_MIN}). "
            "Run `delta update` to update Delta."
        )
    if c_min > SUPPORTED_CONTRACT_MAX:
        raise DeltaError(
            f"Delta CLI requires minimum contract {c_min}, newer than plugin max {SUPPORTED_CONTRACT_MAX}. "
            "Update delta-agent-bridge."
        )
    return {"min": c_min, "max": c_max}


def resolve_git_root(cwd: Optional[str]) -> Optional[str]:
    """Return the canonical Git repository top-level directory for `cwd`, or None."""
    if not cwd or not os.path.isdir(cwd):
        return None
    try:
        proc = subprocess.run(
            ["git", "-C", cwd, "rev-parse", "--show-toplevel"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    root = proc.stdout.strip()
    return os.path.realpath(root) if root and os.path.isdir(root) else None


def resolve_git_dir(repo_root: str) -> Optional[str]:
    """Return the `.git` directory (handling worktrees where `.git` is a file)."""
    try:
        proc = subprocess.run(
            ["git", "-C", repo_root, "rev-parse", "--git-dir"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    raw = proc.stdout.strip()
    if not raw:
        return None
    if not os.path.isabs(raw):
        raw = os.path.join(repo_root, raw)
    return os.path.realpath(raw)


def org_list(cwd: Optional[str] = None) -> List[Dict[str, Any]]:
    data = run_delta(["org", "list"], cwd=cwd, timeout=20)
    if isinstance(data, dict) and isinstance(data.get("organizations"), list):
        return [o for o in data["organizations"] if isinstance(o, dict)]
    if isinstance(data, list):
        return [o for o in data if isinstance(o, dict)]
    return []


def org_switch(org_id: str, cwd: Optional[str] = None) -> Any:
    return run_delta(["org", "switch", org_id], cwd=cwd, timeout=20)


def thread_create(
    *,
    source: str,
    external_id: str,
    organization: Optional[str] = None,
    visibility: Optional[str] = None,
    parent: Optional[str] = None,
    name: Optional[str] = None,
    shared_worktrees: bool = False,
    isolated_worktrees: bool = False,
    title: Optional[str] = None,
    cwd: Optional[str] = None,
) -> Dict[str, Any]:
    args: List[str] = ["thread", "create", "--source", source, "--external-id", external_id]
    if organization:
        args.extend(["--organization", organization])
    if visibility:
        args.extend(["--visibility", visibility])
    if parent:
        args.extend(["--parent", parent])
    if name:
        args.extend(["--name", name])
    if shared_worktrees:
        args.append("--shared-worktrees")
    if isolated_worktrees:
        args.append("--isolated-worktrees")
    if title:
        args.extend(["--title", title])
    res = run_delta(args, cwd=cwd, timeout=30)
    if not isinstance(res, dict):
        raise DeltaError(f"Unexpected thread create response: {res!r}")
    return res


def extract_next_sequence(status_info: Any) -> int:
    """Return `producer.next_sequence` (or top-level `next_sequence`) from `thread status`, defaulting to 1."""
    if not isinstance(status_info, dict):
        return 1
    producer = status_info.get("producer")
    if isinstance(producer, dict):
        nested = producer.get("next_sequence")
        if type(nested) is int and nested >= 1:
            return nested
    top = status_info.get("next_sequence")
    if type(top) is int and top >= 1:
        return top
    return 1


def thread_status(
    thread: str,
    *,
    source: str,
    external_id: str,
    cwd: Optional[str] = None,
) -> Dict[str, Any]:
    res = run_delta(
        ["thread", "status", thread, "--source", source, "--external-id", external_id],
        cwd=cwd,
        timeout=20,
    )
    if not isinstance(res, dict):
        raise DeltaError(f"Unexpected thread status response: {res!r}")
    return res


def thread_append(
    thread: str,
    *,
    source: str,
    external_id: str,
    producer_name: str,
    jsonl_payload: str,
    acknowledge: str = "local",
    cwd: Optional[str] = None,
) -> str:
    args = [
        "thread",
        "append",
        thread,
        "--source",
        source,
        "--external-id",
        external_id,
        "--producer-name",
        producer_name,
        "--acknowledge",
        acknowledge,
    ]
    return run_delta_raw_stdout(args, cwd=cwd, stdin_text=jsonl_payload, timeout=45)


def append_direct_message(
    thread: str,
    *,
    source: str,
    external_id: str,
    producer_name: str,
    text: str,
    role: str = "agent",
    message_id: Optional[str] = None,
    cwd: Optional[str] = None,
) -> Dict[str, Any]:
    """Append a message via `delta thread append`, wrapping agent posts in a fresh turn."""
    st = thread_status(thread, source=source, external_id=external_id, cwd=cwd)
    start_seq = extract_next_sequence(st)
    mid = message_id or f"{source}:{int(time.time() * 1000)}"

    if role == "user":
        envelope = {
            "schemaVersion": 1,
            "sequence": start_seq,
            "update": {
                "sessionUpdate": "user_message",
                "messageId": mid,
                "content": [{"type": "text", "text": text}],
            },
        }
        raw_out = thread_append(
            thread,
            source=source,
            external_id=external_id,
            producer_name=producer_name,
            jsonl_payload=json.dumps(envelope, ensure_ascii=False) + "\n",
            acknowledge="local",
            cwd=cwd,
        )
        return {
            "sequence": start_seq,
            "turn_sequence": None,
            "next_sequence": start_seq + 1,
            "message_id": mid,
            "receipt": raw_out.strip(),
        }

    records = [
        {
            "schemaVersion": 1,
            "sequence": start_seq,
            "turnSequence": start_seq,
            "update": {"sessionUpdate": "state_update", "state": "running"},
        },
        {
            "schemaVersion": 1,
            "sequence": start_seq + 1,
            "turnSequence": start_seq,
            "update": {
                "sessionUpdate": "agent_message",
                "messageId": mid,
                "content": [{"type": "text", "text": text}],
            },
        },
        {
            "schemaVersion": 1,
            "sequence": start_seq + 2,
            "turnSequence": start_seq,
            "update": {"sessionUpdate": "state_update", "state": "idle"},
        },
    ]
    payload = "".join(json.dumps(rec, ensure_ascii=False) + "\n" for rec in records)
    raw_out = thread_append(
        thread,
        source=source,
        external_id=external_id,
        producer_name=producer_name,
        jsonl_payload=payload,
        acknowledge="local",
        cwd=cwd,
    )
    return {
        "sequence": start_seq + 1,
        "turn_sequence": start_seq,
        "next_sequence": start_seq + 3,
        "message_id": mid,
        "receipt": raw_out.strip(),
    }


def thread_share(thread: str, *, visibility: str = "organization", cwd: Optional[str] = None) -> Any:
    return run_delta(["thread", "share", thread, "--visibility", visibility], cwd=cwd, timeout=30)


def thread_unshare(thread: str, *, cwd: Optional[str] = None) -> Any:
    return run_delta(["thread", "unshare", thread], cwd=cwd, timeout=30)


def thread_invite(thread: str, emails: List[str], *, cwd: Optional[str] = None) -> Any:
    return run_delta(["thread", "invite", thread, *emails], cwd=cwd, timeout=30)


def thread_fork(thread: str, *, name: Optional[str] = None, subthread: bool = False, cwd: Optional[str] = None) -> Any:
    args = ["thread", "fork", thread]
    if name:
        args.extend(["--name", name])
    if subthread:
        args.append("--subthread")
    return run_delta(args, cwd=cwd, timeout=45)


def thread_stop(thread: str, *, cwd: Optional[str] = None) -> Any:
    return run_delta(["thread", "stop", thread], cwd=cwd, timeout=20)


def thread_send(
    target_thread: str,
    message: str,
    *,
    from_thread: Optional[str] = None,
    cwd: Optional[str] = None,
) -> Any:
    args = ["thread", "send", target_thread]
    if from_thread:
        args.extend(["--from", from_thread])
    return run_delta(args, cwd=cwd, stdin_text=message, timeout=30)


def thread_capture_start(
    thread: str,
    *,
    source: str,
    external_id: str,
    tool_call_id: str,
    owner_pid: Optional[int] = None,
    started_at_ms: Optional[int] = None,
    cwd: Optional[str] = None,
) -> Any:
    args = [
        "thread",
        "capture",
        "start",
        thread,
        "--source",
        source,
        "--external-id",
        external_id,
        "--tool-call-id",
        tool_call_id,
    ]
    if owner_pid is not None:
        args.extend(["--owner-pid", str(owner_pid)])
    if started_at_ms is not None:
        args.extend(["--started-at", str(started_at_ms)])
    return run_delta(args, cwd=cwd, timeout=15)


def thread_capture_stop(
    thread: str,
    *,
    source: str,
    external_id: str,
    tool_call_id: str,
    ended_at_ms: Optional[int] = None,
    cwd: Optional[str] = None,
) -> Any:
    args = [
        "thread",
        "capture",
        "stop",
        thread,
        "--source",
        source,
        "--external-id",
        external_id,
        "--tool-call-id",
        tool_call_id,
    ]
    if ended_at_ms is not None:
        args.extend(["--ended-at", str(ended_at_ms)])
    return run_delta(args, cwd=cwd, timeout=15)


def worktree_list(thread: Optional[str] = None, *, cwd: Optional[str] = None) -> Any:
    args = ["worktree", "list"]
    if thread:
        args.append(thread)
    return run_delta(args, cwd=cwd, timeout=20)


def worktree_create(repo_root: str, *, cwd: Optional[str] = None) -> Dict[str, Any]:
    res = run_delta(["worktree", "create", repo_root], cwd=cwd or repo_root, timeout=30)
    if not isinstance(res, dict):
        raise DeltaError(f"Unexpected worktree create response: {res!r}")
    return res


def worktree_attach(reference: str, thread: str, *, cwd: Optional[str] = None) -> Any:
    return run_delta(["worktree", "attach", reference, "--thread", thread], cwd=cwd, timeout=20)
