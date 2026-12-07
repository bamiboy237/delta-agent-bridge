"""Global configuration and per-repository `.delta/settings.json` sync policies."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path
from typing import Any, Dict, Optional

from . import (
    DEFAULT_IDLE_TIMEOUT_SECONDS,
    DEFAULT_INBOUND_BUDGET_CHARS,
    DEFAULT_MAX_THINKING_CHARS,
    DEFAULT_RECORD_DETAIL,
)
from .cli import DeltaError, org_list, resolve_git_dir

VALID_SYNC_MODES = ("private", "team", "manual")
VALID_RECORD_DETAILS = ("compact", "full")


def data_dir() -> Path:
    """Resolve persistent plugin state directory."""
    raw = (
        os.environ.get("DELTA_BRIDGE_DATA")
        or os.environ.get("PLUGIN_DATA")
        or os.path.expanduser("~/.local/state/delta-agent-bridge")
    )
    path = Path(os.path.expanduser(raw))
    path.mkdir(parents=True, exist_ok=True)
    return path


def _atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{path.name}.", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False)
            handle.write("\n")
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def default_global_config() -> Dict[str, Any]:
    return {
        "auto_record": True,
        "default_organization": None,
        "default_sync_mode": "private",
        "record_detail": DEFAULT_RECORD_DETAIL,
        "include_thinking": True,
        "max_thinking_chars": DEFAULT_MAX_THINKING_CHARS,
        "inbound_budget_chars": DEFAULT_INBOUND_BUDGET_CHARS,
        "idle_timeout_seconds": DEFAULT_IDLE_TIMEOUT_SECONDS,
        "enable_edit_capture": True,
    }


def load_global_config() -> Dict[str, Any]:
    cfg = default_global_config()
    cfg_path = data_dir() / "config.json"
    if not cfg_path.is_file():
        return cfg
    try:
        loaded = json.loads(cfg_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return cfg
    if isinstance(loaded, dict):
        for key, val in loaded.items():
            if val is not None or key in cfg:
                cfg[key] = val
    if cfg.get("default_sync_mode") not in VALID_SYNC_MODES:
        cfg["default_sync_mode"] = "private"
    if cfg.get("record_detail") not in VALID_RECORD_DETAILS:
        cfg["record_detail"] = DEFAULT_RECORD_DETAIL
    return cfg


def save_global_config(updates: Dict[str, Any]) -> Dict[str, Any]:
    cfg = load_global_config()
    cfg.update(updates)
    _atomic_write_json(data_dir() / "config.json", cfg)
    return cfg


def load_repo_policy(repo_root: Optional[str]) -> Dict[str, Any]:
    """Read `.delta/settings.json` from `repo_root` if present."""
    if not repo_root:
        return {}
    settings_path = Path(repo_root) / ".delta" / "settings.json"
    if not settings_path.is_file():
        return {}
    try:
        data = json.loads(settings_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    if not isinstance(data, dict):
        return {}
    out: Dict[str, Any] = {}
    mode = data.get("sync_mode")
    if mode in VALID_SYNC_MODES:
        out["sync_mode"] = mode
    org_id = data.get("organization_id")
    if isinstance(org_id, str) and org_id.strip():
        out["organization_id"] = org_id.strip()
    return out


def ensure_git_info_exclude(repo_root: str, entry: str = ".delta/settings.json") -> None:
    """Keep `.delta/settings.json` out of Git status without modifying `.gitignore`."""
    git_dir = resolve_git_dir(repo_root)
    if not git_dir:
        return
    exclude_path = Path(git_dir) / "info" / "exclude"
    exclude_path.parent.mkdir(parents=True, exist_ok=True)
    existing = ""
    if exclude_path.is_file():
        existing = exclude_path.read_text(encoding="utf-8")
        lines = [line.strip() for line in existing.splitlines()]
        if entry in lines or ".delta/" in lines:
            return
    prefix = "" if (not existing or existing.endswith("\n")) else "\n"
    with exclude_path.open("a", encoding="utf-8") as handle:
        handle.write(f"{prefix}{entry}\n")


def save_repo_policy(
    repo_root: str,
    *,
    sync_mode: str,
    organization_id: Optional[str] = None,
) -> Path:
    if sync_mode not in VALID_SYNC_MODES:
        raise DeltaError(f"Invalid sync_mode {sync_mode!r}; expected one of {VALID_SYNC_MODES}.")
    settings_path = Path(repo_root) / ".delta" / "settings.json"
    payload: Dict[str, Any] = {"sync_mode": sync_mode}
    if organization_id:
        payload["organization_id"] = organization_id
    _atomic_write_json(settings_path, payload)
    ensure_git_info_exclude(repo_root)
    return settings_path


def resolve_sync_mode(repo_root: Optional[str], global_cfg: Dict[str, Any]) -> str:
    repo_policy = load_repo_policy(repo_root)
    mode = repo_policy.get("sync_mode") or global_cfg.get("default_sync_mode") or "private"
    return mode if mode in VALID_SYNC_MODES else "private"


def resolve_organization(
    repo_root: Optional[str],
    global_cfg: Optional[Dict[str, Any]] = None,
    *,
    cwd: Optional[str] = None,
) -> Optional[str]:
    """Resolve organization ID: repo policy -> global config -> Delta current/single org."""
    cfg = global_cfg if global_cfg is not None else load_global_config()
    repo_policy = load_repo_policy(repo_root)
    if repo_policy.get("organization_id"):
        return str(repo_policy["organization_id"])
    if isinstance(cfg.get("default_organization"), str) and cfg["default_organization"].strip():
        return cfg["default_organization"].strip()
    try:
        orgs = org_list(cwd=cwd or repo_root)
    except DeltaError:
        return None
    for org in orgs:
        if org.get("current") is True and org.get("id"):
            return str(org["id"])
    if len(orgs) == 1 and orgs[0].get("id"):
        return str(orgs[0]["id"])
    return None
