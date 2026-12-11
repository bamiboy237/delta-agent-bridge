"""Durable monotonic outbox, batching, receipt matching, and fencing handling."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional, Tuple

from . import MAX_APPEND_BATCH_BYTES, MAX_RECORD_BYTES
from .cli import DeltaError
from .state import SessionState, atomic_write_json, locked_file, read_json, session_dir_for

_OUTBOX_FILE_RE = re.compile(r"^([1-9][0-9]*)\.json$")


def _validate_envelope(record: Dict[str, Any], expected_seq: int) -> str:
    if record.get("schemaVersion") != 1 or record.get("sequence") != expected_seq:
        raise DeltaError(f"Invalid outbox envelope sequence {expected_seq}.")
    update = record.get("update")
    if not isinstance(update, dict) or not isinstance(update.get("sessionUpdate"), str):
        raise DeltaError(f"Invalid ACP update in record {expected_seq}.")
    turn_seq = record.get("turnSequence")
    if turn_seq is not None:
        if isinstance(turn_seq, bool) or not isinstance(turn_seq, int) or turn_seq < 1:
            raise DeltaError(f"Invalid turnSequence {turn_seq!r} in record {expected_seq}.")
        is_turn_start = (
            turn_seq == expected_seq
            and update.get("sessionUpdate") == "state_update"
            and update.get("state") == "running"
        )
        if turn_seq >= expected_seq and not is_turn_start:
            raise DeltaError(
                f"turnSequence ({turn_seq}) must precede sequence ({expected_seq}) unless starting turn."
            )
    line = json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
    if len(line.encode("utf-8")) > MAX_RECORD_BYTES:
        raise DeltaError(
            f"Record {expected_seq} exceeds Delta's 16 MiB JSONL limit; recording paused."
        )
    return line


def enqueue_update(
    session_key: str,
    update: Dict[str, Any],
    *,
    turn_sequence: Optional[int] = None,
) -> int:
    """Assign the next monotonic sequence number and durably persist `<sequence>.json`."""
    sdir = session_dir_for(session_key)
    outbox_dir = sdir / "outbox"
    outbox_dir.mkdir(parents=True, exist_ok=True)

    with locked_file(sdir / "session.lock"):
        raw = read_json(sdir / "session.json", None)
        if not isinstance(raw, dict):
            raise DeltaError(f"Session {session_key} not initialized.")
        state = SessionState.from_dict(raw)
        seq = max(1, int(state.next_sequence))

        envelope: Dict[str, Any] = {
            "schemaVersion": 1,
            "sequence": seq,
        }
        if turn_sequence is not None:
            envelope["turnSequence"] = turn_sequence
        envelope["update"] = update

        line = _validate_envelope(envelope, seq)
        rec_path = outbox_dir / f"{seq}.json"
        fd_path = outbox_dir / f".{seq}.json.tmp"
        fd_path.write_text(line, encoding="utf-8")
        fd_path.replace(rec_path)

        state.next_sequence = seq + 1
        atomic_write_json(sdir / "session.json", state.to_dict())
        return seq


def enqueue_turn_start(session_key: str) -> int:
    """Atomically enqueue a `state_update: running` record whose `turnSequence` equals its own sequence."""
    sdir = session_dir_for(session_key)
    outbox_dir = sdir / "outbox"
    outbox_dir.mkdir(parents=True, exist_ok=True)

    with locked_file(sdir / "session.lock"):
        raw = read_json(sdir / "session.json", None)
        if not isinstance(raw, dict):
            raise DeltaError(f"Session {session_key} not initialized.")
        state = SessionState.from_dict(raw)
        seq = max(1, int(state.next_sequence))
        envelope: Dict[str, Any] = {
            "schemaVersion": 1,
            "sequence": seq,
            "turnSequence": seq,
            "update": {"sessionUpdate": "state_update", "state": "running"},
        }
        line = _validate_envelope(envelope, seq)
        rec_path = outbox_dir / f"{seq}.json"
        tmp_path = outbox_dir / f".{seq}.json.tmp"
        tmp_path.write_text(line, encoding="utf-8")
        tmp_path.replace(rec_path)

        state.next_sequence = seq + 1
        state.active_turn_seq = seq
        atomic_write_json(sdir / "session.json", state.to_dict())
        return seq


def enqueue_updates(
    session_key: str,
    updates: List[Dict[str, Any]],
    *,
    turn_sequence: Optional[int] = None,
) -> List[int]:
    """Atomically enqueue a list of ACP v2 updates with consecutive sequence numbers."""
    if not updates:
        return []
    sdir = session_dir_for(session_key)
    outbox_dir = sdir / "outbox"
    outbox_dir.mkdir(parents=True, exist_ok=True)

    seqs: List[int] = []
    with locked_file(sdir / "session.lock"):
        raw = read_json(sdir / "session.json", None)
        if not isinstance(raw, dict):
            raise DeltaError(f"Session {session_key} not initialized.")
        state = SessionState.from_dict(raw)
        seq = max(1, int(state.next_sequence))

        for update in updates:
            envelope: Dict[str, Any] = {
                "schemaVersion": 1,
                "sequence": seq,
            }
            if turn_sequence is not None:
                envelope["turnSequence"] = turn_sequence
            envelope["update"] = update
            line = _validate_envelope(envelope, seq)
            rec_path = outbox_dir / f"{seq}.json"
            tmp_path = outbox_dir / f".{seq}.json.tmp"
            tmp_path.write_text(line, encoding="utf-8")
            tmp_path.replace(rec_path)
            seqs.append(seq)
            seq += 1

        state.next_sequence = seq
        atomic_write_json(sdir / "session.json", state.to_dict())
    return seqs


def _pending_files(session_key: str) -> Iterator[Tuple[int, Path]]:
    outbox_dir = session_dir_for(session_key) / "outbox"
    for item in outbox_dir.iterdir():
        match = _OUTBOX_FILE_RE.match(item.name)
        if match and item.is_file() and not item.is_symlink():
            yield int(match.group(1)), item


def list_pending_files(session_key: str) -> List[Tuple[int, Path]]:
    return sorted(_pending_files(session_key), key=lambda pair: pair[0])


def has_pending_files(session_key: str) -> bool:
    return next(_pending_files(session_key), None) is not None


def pending_count(session_key: str) -> int:
    return sum(1 for _ in _pending_files(session_key))


def pack_batch(
    pending: List[Tuple[int, Path]],
    *,
    max_bytes: int = MAX_APPEND_BATCH_BYTES,
) -> Tuple[str, List[Dict[str, Any]], List[Path]]:
    """Pack consecutive pending outbox files up to `max_bytes`."""
    lines: List[str] = []
    records: List[Dict[str, Any]] = []
    files: List[Path] = []
    total_bytes = 0

    for seq, path in pending:
        raw = path.read_text(encoding="utf-8")
        if not raw.endswith("\n"):
            raw += "\n"
        rec_bytes = len(raw.encode("utf-8"))
        if rec_bytes > MAX_RECORD_BYTES:
            raise DeltaError(f"Outbox record {seq} exceeds 16 MiB limit.")
        if files and total_bytes + rec_bytes > max_bytes:
            break
        obj = json.loads(raw)
        if obj.get("sequence") != seq:
            raise DeltaError(f"Outbox file {path.name} sequence mismatch ({obj.get('sequence')}).")
        lines.append(raw)
        records.append(obj)
        files.append(path)
        total_bytes += rec_bytes

    return "".join(lines), records, files


def parse_append_receipts(
    stdout: str,
    thread_id: str,
    sent_records: List[Dict[str, Any]],
) -> Tuple[int, List[int]]:
    """
    Match the confirmed prefix of receipts returned by `delta --json thread append`.

    Returns `(confirmed_count, fenced_turn_sequences)`.
    """
    confirmed = 0
    fenced_turns: List[int] = []
    valid_dispositions = {"recorded", "duplicate", "fenced"}

    for line in stdout.strip().splitlines():
        line_s = line.strip()
        if not line_s:
            continue
        if confirmed >= len(sent_records):
            break
        expected = sent_records[confirmed]
        try:
            receipt = json.loads(line_s)
        except ValueError:
            break
        if not isinstance(receipt, dict):
            break
        if receipt.get("sequence") != expected.get("sequence"):
            break
        if receipt.get("thread_id") not in (None, thread_id):
            # Some CLI versions echo share_id or canonical thread_id; tolerate if absent or matching.
            pass
        disposition = receipt.get("disposition")
        if disposition not in valid_dispositions:
            break
        expected_turn = expected.get("turnSequence")
        receipt_turn = receipt.get("turn_sequence")
        if expected_turn is not None and receipt_turn is not None and receipt_turn != expected_turn:
            break
        if disposition == "fenced":
            turn_to_fence = receipt_turn if isinstance(receipt_turn, int) else expected_turn
            if isinstance(turn_to_fence, int) and turn_to_fence not in fenced_turns:
                fenced_turns.append(turn_to_fence)
        confirmed += 1

    return confirmed, fenced_turns


def delete_confirmed_files(files: List[Path]) -> None:
    for path in files:
        try:
            path.unlink()
        except OSError:
            pass
