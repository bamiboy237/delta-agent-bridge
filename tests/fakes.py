"""Fake `delta` CLI harness for deterministic offline tests."""

from __future__ import annotations

import json
import os
import stat
from pathlib import Path
from typing import Any, Dict

FAKE_DELTA_SCRIPT = """#!/usr/bin/env python3
import json
import os
import sys
import time
from pathlib import Path

STATE_FILE = Path(os.environ["FAKE_DELTA_STATE"])

def load_state():
    if STATE_FILE.is_file():
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    return {
        "contract": {"operation": "contract", "min": 8, "max": 13},
        "orgs": [{"id": "org_1", "name": "Test Org", "current": True}],
        "threads": {},
        "worktrees": [],
        "append_mode": "ok",  # ok | fence_turn | reload_required | retryable_error
        "watch_frames": [],
        "calls": [],
    }

def save_state(st):
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(st, indent=2), encoding="utf-8")

args = sys.argv[1:]
use_json = False
clean_args = []
for a in args:
    if a == "--json" or a.startswith("--json="):
        use_json = True
    else:
        clean_args.append(a)

st = load_state()
st["calls"].append(clean_args)
save_state(st)

def out(obj):
    sys.stdout.write(json.dumps(obj) + "\\n")
    sys.stdout.flush()

def err(code, msg, retryable=False, retry_after_ms=None, exit_code=1):
    payload = {"error": {"code": code, "message": msg, "retryable": retryable}}
    if retry_after_ms is not None:
        payload["error"]["retry_after_ms"] = retry_after_ms
    out(payload)
    sys.exit(exit_code)

if clean_args[:2] == ["thread", "contract"]:
    out(st["contract"])
    sys.exit(0)

if clean_args[:2] == ["org", "list"]:
    out({"operation": "listed", "organizations": st["orgs"]})
    sys.exit(0)

if clean_args[:2] == ["org", "switch"]:
    target = clean_args[2]
    for o in st["orgs"]:
        o["current"] = (o["id"] == target)
    save_state(st)
    out({"operation": "switched", "organization_id": target})
    sys.exit(0)

if clean_args[:2] == ["worktree", "list"]:
    out(st["worktrees"])
    sys.exit(0)

if clean_args[:2] == ["worktree", "create"]:
    ref = f"wt_{len(st['worktrees']) + 1}"
    st["worktrees"].append({"reference": ref, "source_path": clean_args[2]})
    save_state(st)
    out({"reference": ref})
    sys.exit(0)

if clean_args[:2] == ["worktree", "attach"]:
    out({"operation": "attached", "reference": clean_args[2]})
    sys.exit(0)

if clean_args[:2] == ["worktree", "mount"]:
    out({"operation": "mounted", "reference": clean_args[2], "directory": clean_args[3]})
    time.sleep(0.5)
    sys.exit(0)

if clean_args[:2] == ["thread", "create"]:
    source = clean_args[clean_args.index("--source") + 1] if "--source" in clean_args else "unknown"
    ext_id = clean_args[clean_args.index("--external-id") + 1] if "--external-id" in clean_args else "ext"
    parent = clean_args[clean_args.index("--parent") + 1] if "--parent" in clean_args else None
    key = f"{source}:{ext_id}"
    tid = st["threads"].get(key, {}).get("thread_id") or f"thread_{len(st['threads']) + 1}"
    ref = f"ref_{tid}" if parent else tid
    st["threads"][key] = {
        "thread_id": tid,
        "reference": ref,
        "parent": parent,
        "records": st["threads"].get(key, {}).get("records", []),
        "next_sequence": st["threads"].get(key, {}).get("next_sequence", 1),
        "visibility": clean_args[clean_args.index("--visibility") + 1] if "--visibility" in clean_args else "private",
    }
    save_state(st)
    out({"thread_id": tid, "reference": ref})
    sys.exit(0)

if clean_args[:2] == ["thread", "status"]:
    target = clean_args[2]
    src = clean_args[clean_args.index("--source") + 1] if "--source" in clean_args else "unknown"
    ext = clean_args[clean_args.index("--external-id") + 1] if "--external-id" in clean_args else "ext"
    next_seq = 1
    for t in st["threads"].values():
        if t.get("thread_id") == target or t.get("reference") == target:
            next_seq = t.get("next_sequence", 1)
            break
    out({
        "operation": "status",
        "thread_id": target,
        "producer": {"source": src, "external_id": ext, "next_sequence": next_seq},
        "upload": {"state": "uploaded"},
    })
    sys.exit(0)

if clean_args[:2] == ["thread", "append"]:
    target = clean_args[2]
    if st["append_mode"] == "reload_required":
        err("reload_required", "thread diverged offline", retryable=False)
    if st["append_mode"] == "retryable_error":
        err("temporary_unavailable", "try again", retryable=True, retry_after_ms=10)
    raw_lines = [l for l in sys.stdin.read().splitlines() if l.strip()]
    for line in raw_lines:
        rec = json.loads(line)
        seq = rec["sequence"]
        turn_seq = rec.get("turnSequence")
        disp = "fenced" if st["append_mode"] == "fence_turn" and turn_seq is not None else "recorded"
        for t in st["threads"].values():
            if t.get("thread_id") == target or t.get("reference") == target:
                t.setdefault("records", []).append(rec)
                t["next_sequence"] = max(t.get("next_sequence", 1), seq + 1)
        out({"thread_id": target, "sequence": seq, "turn_sequence": turn_seq, "disposition": disp})
    save_state(st)
    sys.exit(0)

if clean_args[:2] == ["thread", "share"]:
    out({"thread_id": clean_args[2], "url": f"https://delta.dev/join/{clean_args[2]}"})
    sys.exit(0)

if clean_args[:2] == ["thread", "unshare"]:
    out({"thread_id": clean_args[2], "visibility": "private"})
    sys.exit(0)

if clean_args[:2] == ["thread", "invite"]:
    out({"thread_id": clean_args[2], "invited": clean_args[3:]})
    sys.exit(0)

if clean_args[:2] == ["thread", "fork"]:
    out({"thread_id": f"{clean_args[2]}_fork"})
    sys.exit(0)

if clean_args[:2] == ["thread", "stop"]:
    out({"thread_id": clean_args[2], "stopped": True})
    sys.exit(0)

if clean_args[:2] == ["thread", "send"]:
    msg = sys.stdin.read()
    out({"target": clean_args[2], "sent": msg})
    sys.exit(0)

if clean_args[:2] == ["thread", "capture"]:
    out({"operation": "captured", "args": clean_args[2:]})
    sys.exit(0)

if clean_args[:2] == ["thread", "list"]:
    out([{"id": t.get("thread_id"), "name": k} for k, t in st["threads"].items()])
    sys.exit(0)

if clean_args[:2] == ["thread", "show"]:
    fmt = clean_args[clean_args.index("--format") + 1] if "--format" in clean_args else "full"
    targets = []
    i = 2
    while i < len(clean_args):
        tok = clean_args[i]
        if tok in ("--format", "--messages"):
            i += 2
            continue
        if tok.startswith("--"):
            i += 1
            continue
        tid = tok.rsplit("/", 1)[-1] if "/" in tok else tok
        targets.append(tid)
        i += 1
    if not targets:
        targets = ["thread_1"]
    if fmt == "summarize":
        out({"id": targets[0], "name": "Fake Thread", "messages": [{"index": 1}, {"index": 2}], "transcript": "Hello world"})
    elif fmt == "prose":
        prose_map = st.get("prose_by_id", {})
        default_prose = [{"number": 1, "role": "user", "text": "hi"}, {"number": 2, "role": "assistant", "text": "bye"}]
        out([{"id": tid, "name": "Fake Thread", "prose": prose_map.get(tid, default_prose)} for tid in targets])
    elif fmt == "comments":
        comments_map = st.get("comments_by_id", {})
        out({"id": targets[0], "name": "Fake Thread", "comments": comments_map.get(targets[0], [])})
    else:
        out({"id": targets[0], "messages": [{"index": 1, "text": "hi"}, {"index": 2, "text": "bye"}]})
    sys.exit(0)

if clean_args[:2] == ["thread", "search"]:
    hits = st.get("search_hits", [])
    q_parts = clean_args[clean_args.index("--") + 1 :] if "--" in clean_args else []
    out({"query": " ".join(q_parts), "returned": len(hits), "hits": hits})
    sys.exit(0)

if clean_args[:2] == ["thread", "tree"]:
    out({"root": clean_args[-1], "children": []})
    sys.exit(0)

if clean_args[:2] == ["thread", "ask"]:
    out({"answer": "fake answer"})
    sys.exit(0)

if clean_args[:2] == ["thread", "sync"]:
    out({"synced": clean_args[2:]})
    sys.exit(0)

if clean_args[:2] == ["thread", "mount"]:
    mount_dir = str(STATE_FILE.parent / "mounted_thread")
    os.makedirs(mount_dir, exist_ok=True)
    out({"directory": mount_dir, "checkouts": [{"name": "repo", "path": mount_dir}]})
    time.sleep(0.5)
    sys.exit(0)

if clean_args[:2] == ["thread", "watch"]:
    for frame in st.get("watch_frames", []):
        out(frame)
    time.sleep(0.3)
    sys.exit(0)

err("unknown_command", f"Unsupported fake delta command: {clean_args}")
"""


def install_fake_delta(tmp_dir: Path, initial_state: Dict[str, Any] | None = None) -> tuple[Path, Path]:
    bin_path = tmp_dir / "delta"
    state_path = tmp_dir / "fake_delta_state.json"
    bin_path.write_text(FAKE_DELTA_SCRIPT, encoding="utf-8")
    bin_path.chmod(bin_path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    if initial_state is not None:
        state_path.write_text(json.dumps(initial_state, indent=2), encoding="utf-8")
    return bin_path, state_path
