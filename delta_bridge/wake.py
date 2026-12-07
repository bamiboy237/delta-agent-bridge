"""Cross-harness wake runner for `@mention` pings and `ping_agent`."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from .cli import DeltaError, extract_next_sequence, thread_append, thread_send, thread_status
from .participants import (
    DEFAULT_MAX_HOPS,
    claim_wake_dispatch,
    format_ping_marker,
    format_roster_context,
    get_participant,
    list_participants,
)
from .state import append_inbox_entry, update_session


def find_harness_bin(binary_name: str) -> Optional[str]:
    candidates = [
        shutil.which(binary_name),
        os.path.expanduser(f"~/.local/bin/{binary_name}"),
        f"/opt/homebrew/bin/{binary_name}",
        f"/usr/local/bin/{binary_name}",
    ]
    for path in candidates:
        if path and os.path.isfile(path) and os.access(path, os.X_OK):
            return path
    return None


def build_wake_prompt(
    thread_id: str,
    participant: Dict[str, Any],
    *,
    sender_label: str,
    message_text: str,
    wake_mode: str,
    hop: int,
    max_hops: int,
    roster_text: str,
) -> str:
    handle = participant.get("handle") or participant.get("source") or "agent"
    if wake_mode == "worktree_edit":
        mode_rule = (
            "PERMISSION MODE (worktree_edit): You may inspect files and make focused edits "
            "inside this thread's mounted worktree, then answer clearly."
        )
    else:
        mode_rule = (
            "PERMISSION MODE (read_only): Inspect files, Git state, or Delta threads ONLY. "
            "Do NOT edit files or run destructive shell commands."
        )
    return (
        f"[Delta Ping for @{handle} in thread {thread_id} (hop {hop + 1}/{max_hops})]\n"
        f"From: {sender_label}\n"
        f"{mode_rule}\n\n"
        f"Thread participant roster:\n{roster_text}\n\n"
        f"Message:\n{message_text}\n\n"
        "Respond concisely for the Delta thread. If you need another participant's input, "
        "mention them explicitly with @handle."
    )


def build_headless_command(
    participant: Dict[str, Any],
    prompt: str,
    *,
    wake_mode: str = "read_only",
    codex_output_path: Optional[str] = None,
) -> List[str]:
    source = str(participant.get("source") or "").lower()
    ext_id = str(participant.get("external_id") or "")
    has_real_id = bool(ext_id and not ext_id.startswith("mcp-"))

    if source == "antigravity":
        agy_bin = find_harness_bin("agy")
        if not agy_bin:
            raise DeltaError("Antigravity CLI (`agy`) not found in PATH or ~/.local/bin.")
        cmd = [agy_bin, "--print", prompt, "--mode", "plan" if wake_mode == "read_only" else "accept-edits"]
        if has_real_id:
            cmd.extend(["--conversation", ext_id])
        return cmd

    if source == "codex":
        codex_bin = find_harness_bin("codex")
        if not codex_bin:
            raise DeltaError("Codex CLI (`codex`) not found in PATH.")
        sandbox_val = "read-only" if wake_mode == "read_only" else "workspace-write"
        if has_real_id:
            cmd = [
                codex_bin,
                "exec",
                "resume",
                "--skip-git-repo-check",
                "-c",
                f'sandbox_mode="{sandbox_val}"',
                "-c",
                'approval_policy="never"',
            ]
            if codex_output_path:
                cmd.extend(["-o", codex_output_path])
            cmd.extend([ext_id, prompt])
            return cmd
        cmd = [
            codex_bin,
            "exec",
            "--skip-git-repo-check",
            "-c",
            f'sandbox_mode="{sandbox_val}"',
            "-c",
            'approval_policy="never"',
        ]
        if codex_output_path:
            cmd.extend(["-o", codex_output_path])
        cmd.append(prompt)
        return cmd

    if source == "claude-code":
        claude_bin = find_harness_bin("claude")
        if not claude_bin:
            raise DeltaError("Claude Code CLI (`claude`) not found in PATH.")
        cmd = [claude_bin, "-p", prompt]
        if has_real_id:
            cmd.extend(["--resume", ext_id])
        if wake_mode == "read_only":
            cmd.extend(["--permission-mode", "plan"])
        return cmd

    raise DeltaError(f"Source {source!r} has no headless CLI wake runner.")


class _HeadlessCommandFailed(DeltaError):
    """Raised when headless CLI returns non-zero or empty output."""


def _run_headless_once(
    participant: Dict[str, Any],
    prompt: str,
    *,
    wake_mode: str = "read_only",
    timeout: int = 180,
) -> str:
    source = str(participant.get("source") or "").lower()
    cwd = participant.get("cwd")
    workdir = cwd if isinstance(cwd, str) and os.path.isdir(cwd) else None

    codex_out_path: Optional[str] = None
    if source == "codex":
        fd, codex_out_path = tempfile.mkstemp(prefix="delta-codex-wake-", suffix=".txt")
        os.close(fd)

    try:
        cmd = build_headless_command(
            participant,
            prompt,
            wake_mode=wake_mode,
            codex_output_path=codex_out_path,
        )
        proc = subprocess.run(
            cmd,
            cwd=workdir,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if proc.returncode != 0:
            err_msg = (proc.stderr or proc.stdout or f"exit code {proc.returncode}").strip()
            raise _HeadlessCommandFailed(f"Headless wake for {source} failed: {err_msg[:400]}")

        reply = ""
        if codex_out_path and os.path.isfile(codex_out_path):
            reply = Path(codex_out_path).read_text(encoding="utf-8", errors="replace").strip()
        if not reply:
            reply = proc.stdout.strip()
        if not reply:
            raise _HeadlessCommandFailed(f"Headless wake for {source} produced an empty reply.")
        return reply
    except subprocess.TimeoutExpired as exc:
        raise DeltaError(f"Headless wake for {source} timed out after {timeout}s.") from exc
    except OSError as exc:
        raise DeltaError(f"Failed to start headless wake for {source}: {exc}") from exc
    finally:
        if codex_out_path and os.path.exists(codex_out_path):
            try:
                os.unlink(codex_out_path)
            except OSError:
                pass


def run_headless_wake(
    participant: Dict[str, Any],
    prompt: str,
    *,
    wake_mode: str = "read_only",
    timeout: int = 180,
) -> str:
    ext_id = str(participant.get("external_id") or "")
    has_real_id = bool(ext_id and not ext_id.startswith("mcp-"))
    try:
        return _run_headless_once(participant, prompt, wake_mode=wake_mode, timeout=timeout)
    except _HeadlessCommandFailed:
        if not has_real_id:
            raise
        stateless_participant = {**participant, "external_id": ""}
        return _run_headless_once(stateless_participant, prompt, wake_mode=wake_mode, timeout=timeout)


def wake_participant(
    thread_id: str,
    target_handle: str,
    *,
    sender_label: str,
    sender_handle: Optional[str],
    message_text: str,
    message_id: Optional[str] = None,
    hop: int = 0,
    from_thread: Optional[str] = None,
    force: bool = False,
) -> Dict[str, Any]:
    reg = list_participants(thread_id)
    participant = get_participant(thread_id, target_handle)
    clean_target = target_handle.lstrip("@").strip().lower()
    if participant is None:
        if clean_target == "delta":
            participant = {
                "handle": "delta",
                "source": "delta",
                "producer_name": "Delta",
                "wake_capable": True,
                "cwd": None,
            }
        else:
            raise DeltaError(f"Participant '@{clean_target}' is not registered in thread {thread_id}.")

    canonical_handle = str(participant.get("handle") or clean_target)
    if sender_handle and sender_handle.lstrip("@").strip().lower() == canonical_handle:
        return {"status": "skipped", "handle": canonical_handle, "reason": "self_mention"}

    max_hops = int(reg.get("max_hops") or DEFAULT_MAX_HOPS)
    if hop >= max_hops:
        return {
            "status": "skipped",
            "handle": canonical_handle,
            "reason": f"hop_limit_reached ({hop}/{max_hops})",
        }

    if message_id and not force:
        claimed, reason = claim_wake_dispatch(thread_id, message_id, canonical_handle, hop=hop)
        if not claimed:
            return {"status": "skipped", "handle": canonical_handle, "reason": reason}

    cwd = participant.get("cwd")
    if canonical_handle == "delta" or participant.get("source") == "delta":
        thread_send(
            thread_id,
            message_text,
            from_thread=from_thread or thread_id,
            cwd=cwd if isinstance(cwd, str) else None,
        )
        return {"status": "sent_to_delta", "handle": canonical_handle, "hop": hop + 1}

    session_key = participant.get("session_key")
    if not participant.get("wake_capable"):
        if isinstance(session_key, str) and session_key:
            append_inbox_entry(
                session_key,
                {
                    "type": "remote_item",
                    "model": f"[Delta Ping] {sender_label} mentioned @{canonical_handle}: {message_text}",
                    "user_markdown": f"**Ping for @{canonical_handle}** from {sender_label}",
                },
            )
        return {
            "status": "queued_inbox",
            "handle": canonical_handle,
            "reason": f"{participant.get('producer_name') or participant.get('source')} has no headless runner; ping queued for next turn.",
        }

    wake_mode = str(reg.get("wake_mode") or "read_only")
    roster_text = format_roster_context(thread_id)
    prompt = build_wake_prompt(
        thread_id,
        participant,
        sender_label=sender_label,
        message_text=message_text,
        wake_mode=wake_mode,
        hop=hop,
        max_hops=max_hops,
        roster_text=roster_text,
    )
    reply = run_headless_wake(participant, prompt, wake_mode=wake_mode)
    marked_reply = f"{reply.rstrip()}\n\n{format_ping_marker(hop + 1, canonical_handle)}"

    source = str(participant.get("source") or "mcp-agent")
    producer_name = str(participant.get("producer_name") or source.capitalize())
    ext_id = str(participant.get("external_id") or f"{source}-wake")
    valid_cwd = cwd if isinstance(cwd, str) and os.path.isdir(cwd) else None

    st = thread_status(thread_id, source=source, external_id=ext_id, cwd=valid_cwd)
    seq = extract_next_sequence(st)
    envelope = {
        "schemaVersion": 1,
        "sequence": seq,
        "update": {
            "sessionUpdate": "agent_message",
            "messageId": f"{source}:wake:{int(time.time() * 1000)}",
            "content": [{"type": "text", "text": marked_reply}],
        },
    }
    thread_append(
        thread_id,
        source=source,
        external_id=ext_id,
        producer_name=producer_name,
        jsonl_payload=json.dumps(envelope, ensure_ascii=False) + "\n",
        acknowledge="local",
        cwd=valid_cwd,
    )
    if isinstance(session_key, str) and session_key:
        next_val = seq + 1
        update_session(session_key, lambda s: setattr(s, "next_sequence", max(int(s.next_sequence), next_val)))
    return {
        "status": "replied",
        "handle": canonical_handle,
        "hop": hop + 1,
        "wake_mode": wake_mode,
        "reply_preview": reply[:240],
    }
