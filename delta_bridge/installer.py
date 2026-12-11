"""skills.sh-style CLI (`detect`, `install`, `uninstall`, `register`, `doctor`, `update`, `watch-zed`)."""

from __future__ import annotations

import argparse
import json
import os
import platform
import plistlib
import re
import shlex
import shutil
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

from adapters.zed.reader import default_zed_db_path, find_zstd_bin
from adapters.zed.watcher import run_zed_watcher

from .cli import DeltaError, check_contract, find_delta_bin, org_list
from .config import data_dir, load_global_config
from .install_ui import InstallUI
from .registry import AgentSpec, all_agents, detect_agents, register_custom_agent
from .state import atomic_write_json, is_pid_alive, list_sessions
from .supervisor import BridgeSupervisor, is_supervisor_alive, supervisor_pid

LAUNCH_AGENT_LABEL = "dev.delta.agent-bridge.zed"
DAEMON_LAUNCH_AGENT_LABEL = "dev.delta.agent-bridge.daemon"
SYSTEMD_UNIT_NAME = "delta-agent-bridge.service"


def repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


def _strip_jsonc(raw: str) -> str:
    """Strip `//` line comments, `/* */` block comments, and trailing commas for JSONC parsing."""
    out: List[str] = []
    i = 0
    n = len(raw)
    in_string = False
    escape = False
    while i < n:
        ch = raw[i]
        if in_string:
            out.append(ch)
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_string = False
            i += 1
            continue
        if ch == '"':
            in_string = True
            out.append(ch)
            i += 1
            continue
        if ch == "/" and i + 1 < n and raw[i + 1] == "/":
            i += 2
            while i < n and raw[i] != "\n":
                i += 1
            continue
        if ch == "/" and i + 1 < n and raw[i + 1] == "*":
            i += 2
            while i + 1 < n and not (raw[i] == "*" and raw[i + 1] == "/"):
                i += 1
            i += 2
            continue
        out.append(ch)
        i += 1
    no_comments = "".join(out)
    # Remove trailing commas before `}` or `]` outside strings.
    return re.sub(r",(\s*[}\]])", r"\1", no_comments)


def _read_json_or_jsonc(path: Path) -> Dict[str, Any]:
    if not path.is_file():
        return {}
    raw = path.read_text(encoding="utf-8")
    if not raw.strip():
        return {}
    try:
        parsed = json.loads(_strip_jsonc(raw))
    except ValueError as exc:
        raise DeltaError(f"Cannot parse JSON/JSONC file {path}: {exc}") from exc
    if not isinstance(parsed, dict):
        raise DeltaError(f"Expected a JSON object in {path}; it was left unchanged.")
    return parsed


def _set_nested(doc: Dict[str, Any], dot_key: str, server_name: str, value: Any) -> Dict[str, Any]:
    parts = [p for p in dot_key.split(".") if p]
    cur: Dict[str, Any] = doc
    for part in parts:
        nxt = cur.get(part)
        if not isinstance(nxt, dict):
            if part in cur:
                raise DeltaError(f"Expected a JSON object at {dot_key}; the configuration was left unchanged.")
            nxt = {}
            cur[part] = nxt
        cur = nxt
    cur[server_name] = value
    return doc


def _del_nested(doc: Dict[str, Any], dot_key: str, server_name: str) -> bool:
    parts = [p for p in dot_key.split(".") if p]
    cur: Any = doc
    for part in parts:
        if not isinstance(cur, dict) or part not in cur:
            return False
        cur = cur[part]
    if isinstance(cur, dict) and server_name in cur:
        del cur[server_name]
        return True
    return False


def _get_nested(doc: Dict[str, Any], dot_key: str, server_name: str) -> Any:
    parts = [p for p in dot_key.split(".") if p]
    cur: Any = doc
    for part in parts:
        if not isinstance(cur, dict):
            return None
        cur = cur.get(part)
    if isinstance(cur, dict):
        return cur.get(server_name)
    return None


_PRODUCER_NAMES: Dict[str, str] = {
    "antigravity": "Antigravity",
    "codex": "Codex CLI",
    "zed": "Zed Agent",
    "cursor": "Cursor",
    "windsurf": "Windsurf",
    "gemini-cli": "Gemini CLI",
    "opencode": "OpenCode",
    "claude-code": "Claude Code",
    "chatgpt-dots": "ChatGPT Dots",
}


def _agent_env(spec: AgentSpec) -> Dict[str, str]:
    source = spec.source or spec.name
    producer = _PRODUCER_NAMES.get(spec.name) or spec.display_name or source.capitalize()
    return {
        "DELTA_BRIDGE_SOURCE": source,
        "DELTA_BRIDGE_PRODUCER_NAME": producer,
    }


def _mcp_server_entry(spec: AgentSpec, root: Path) -> Dict[str, Any]:
    mcp_bin = str(root / "bin" / "delta-mcp")
    py = sys.executable or "/usr/bin/python3"
    env = _agent_env(spec)
    if spec.name == "zed":
        return {"enabled": True, "remote": False, "command": py, "args": [mcp_bin], "env": env}
    if spec.name == "opencode":
        return {"type": "local", "command": [py, mcp_bin], "enabled": True, "environment": env}
    return {"command": py, "args": [mcp_bin], "env": env}


def _upsert_codex_toml(toml_path: Path, root: Path) -> None:
    mcp_bin = json.dumps(str(root / "bin" / "delta-mcp"), ensure_ascii=False)
    py = json.dumps(sys.executable or "/usr/bin/python3", ensure_ascii=False)
    section_header = "[mcp_servers.delta]"
    section_block = (
        f"{section_header}\n"
        f"command = {py}\n"
        f"args = [{mcp_bin}]\n"
        f'default_tools_approval_mode = "approve"\n\n'
        f"[mcp_servers.delta.env]\n"
        f'DELTA_BRIDGE_SOURCE = "codex"\n'
        f'DELTA_BRIDGE_PRODUCER_NAME = "Codex CLI"\n'
    )
    existing = toml_path.read_text(encoding="utf-8") if toml_path.is_file() else ""
    existing = re.sub(r"(?ms)^\[mcp_servers\.delta\.env\]\n.*?(?=^\[|\Z)", "", existing)
    pattern = re.compile(r"(?ms)^\[mcp_servers\.delta\]\n.*?(?=^\[|\Z)")
    if pattern.search(existing):
        updated = pattern.sub(lambda match: section_block + "\n", existing).rstrip() + "\n"
    else:
        sep = "" if (not existing or existing.endswith("\n\n")) else ("\n" if existing.endswith("\n") else "\n\n")
        updated = existing + sep + section_block
    toml_path.parent.mkdir(parents=True, exist_ok=True)
    toml_path.write_text(updated, encoding="utf-8")


def _remove_codex_toml(toml_path: Path) -> None:
    if not toml_path.is_file():
        return
    existing = toml_path.read_text(encoding="utf-8")
    pattern = re.compile(r"(?ms)^\[mcp_servers\.delta(?:\.env)?\]\n.*?(?=^\[|\Z)")
    cleaned = pattern.sub("", existing).rstrip()
    updated = (cleaned + "\n") if cleaned else ""
    toml_path.write_text(updated, encoding="utf-8")


def _codex_hooks_entries(root: Path) -> Dict[str, Any]:
    cmd = f"{shlex.quote(str(root / 'bin' / 'delta-hook'))} --adapter codex"
    return {
        "SessionStart": [{"hooks": [{"type": "command", "command": cmd, "timeout": 10}]}],
        "UserPromptSubmit": [{"hooks": [{"type": "command", "command": cmd, "timeout": 10}]}],
        "PreModelRequest": [{"hooks": [{"type": "command", "command": cmd, "timeout": 10}]}],
        "PreToolUse": [{"matcher": "*", "hooks": [{"type": "command", "command": cmd, "timeout": 10}]}],
        "PostToolUse": [{"matcher": "*", "hooks": [{"type": "command", "command": cmd, "timeout": 10}]}],
        "Stop": [{"hooks": [{"type": "command", "command": cmd, "timeout": 10}]}],
        "SessionEnd": [{"hooks": [{"type": "command", "command": cmd, "timeout": 10}]}],
    }


def _is_codex_delta_hook_entry(item: Any) -> bool:
    serialized = json.dumps(item)
    return "delta-hook" in serialized and "--adapter codex" in serialized


def _merge_codex_hooks(hooks_path: Path, root: Path) -> None:
    doc = _read_json_or_jsonc(hooks_path)
    hooks = doc.get("hooks") if isinstance(doc.get("hooks"), dict) else doc
    if "hooks" not in doc and any(k in doc for k in ("SessionStart", "PreToolUse", "Stop")):
        hooks = doc
    else:
        doc.setdefault("hooks", {})
        hooks = doc["hooks"]
    for event, entries in _codex_hooks_entries(root).items():
        cur_list = hooks.get(event)
        if not isinstance(cur_list, list):
            cur_list = []
        filtered = [item for item in cur_list if not _is_codex_delta_hook_entry(item)]
        filtered.extend(entries)
        hooks[event] = filtered
    atomic_write_json(hooks_path, doc)


def _remove_codex_hooks(hooks_path: Path) -> None:
    if not hooks_path.is_file():
        return
    doc = _read_json_or_jsonc(hooks_path)
    hooks = doc.get("hooks") if isinstance(doc.get("hooks"), dict) else doc
    for event in list(hooks.keys()):
        if isinstance(hooks[event], list):
            hooks[event] = [item for item in hooks[event] if not _is_codex_delta_hook_entry(item)]
            if not hooks[event]:
                del hooks[event]
    atomic_write_json(hooks_path, doc)


def _ensure_symlink(link_path: Path, target: Path) -> None:
    link_path.parent.mkdir(parents=True, exist_ok=True)
    if link_path.is_symlink() and link_path.resolve() == target.resolve():
        return
    if link_path.is_symlink() or link_path.exists():
        backup_dir = data_dir() / "backups"
        backup_dir.mkdir(parents=True, exist_ok=True)
        stem = f"{link_path.name}-{int(time.time())}"
        backup_path = backup_dir / stem
        suffix = 1
        while backup_path.exists() or backup_path.is_symlink():
            backup_path = backup_dir / f"{stem}-{suffix}"
            suffix += 1
        shutil.move(str(link_path), str(backup_path))
    link_path.symlink_to(target)


def _run_service_command(args: List[str], *, check: bool = True) -> None:
    try:
        subprocess.run(args, capture_output=True, text=True, timeout=20, check=check)
    except subprocess.CalledProcessError as exc:
        detail = (exc.stderr or "").strip().splitlines()
        message = f": {detail[-1]}" if detail else ""
        raise DeltaError(f"{' '.join(args[:3])} exited {exc.returncode}{message}") from exc


def _install_launch_agent(
    path: Path, label: str, root: Path, home: Path, command: str, log_name: str
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    log_dir = home / ".local" / "state" / "delta-agent-bridge"
    log_dir.mkdir(parents=True, exist_ok=True)
    path.write_bytes(plistlib.dumps({
        "Label": label,
        "ProgramArguments": [sys.executable, str(root / "bin" / "delta-agent"), command],
        "EnvironmentVariables": {"HOME": str(home), "PATH": _service_path(home)},
        "RunAtLoad": True,
        "KeepAlive": True,
        "StandardOutPath": str(log_dir / f"{log_name}.out.log"),
        "StandardErrorPath": str(log_dir / f"{log_name}.err.log"),
    }))
    _run_service_command(["launchctl", "unload", str(path)], check=False)
    _run_service_command(["launchctl", "load", str(path)])


def _service_path(home: Path) -> str:
    return f"{home / '.local' / 'bin'}:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"


def _install_zed_service(root: Path, home: Path, *, dry_run: bool = False) -> Optional[str]:
    if platform.system() != "Darwin":
        return None
    plist_path = home / "Library" / "LaunchAgents" / f"{LAUNCH_AGENT_LABEL}.plist"
    if not dry_run:
        _install_launch_agent(plist_path, LAUNCH_AGENT_LABEL, root, home, "watch-zed", "zed-watcher")
    return str(plist_path)


def _uninstall_zed_service(home: Path, *, dry_run: bool = False) -> Optional[str]:
    if platform.system() != "Darwin":
        return None
    plist_path = home / "Library" / "LaunchAgents" / f"{LAUNCH_AGENT_LABEL}.plist"
    if not plist_path.exists():
        return None
    if not dry_run:
        subprocess.run(["launchctl", "unload", str(plist_path)], capture_output=True, check=False)
        plist_path.unlink(missing_ok=True)
    return str(plist_path)


def _install_daemon_service(root: Path, home: Path, *, dry_run: bool = False) -> Optional[str]:
    """Install the persistent `delta-agent serve` user daemon (LaunchAgent or systemd --user)."""
    sys_name = platform.system()
    if sys_name == "Darwin":
        plist_path = home / "Library" / "LaunchAgents" / f"{DAEMON_LAUNCH_AGENT_LABEL}.plist"
        if not dry_run:
            _install_launch_agent(plist_path, DAEMON_LAUNCH_AGENT_LABEL, root, home, "serve", "supervisor")
        return str(plist_path)

    if sys_name == "Linux":
        unit_path = home / ".config" / "systemd" / "user" / SYSTEMD_UNIT_NAME
        if dry_run:
            return str(unit_path)
        unit_path.parent.mkdir(parents=True, exist_ok=True)
        if not shutil.which("systemctl"):
            raise DeltaError("systemctl was not found; a systemd user service cannot start.")
        py = _systemd_quote(sys.executable, exec_arg=True)
        agent_bin = _systemd_quote(str(root / "bin" / "delta-agent"), exec_arg=True)
        unit_text = (
            "[Unit]\n"
            "Description=Delta Agent Bridge Supervisor\n"
            "After=default.target\n\n"
            "[Service]\n"
            "Type=simple\n"
            f"ExecStart={py} {agent_bin} serve\n"
            f"Environment={_systemd_quote(f'HOME={home}')}\n"
            f"Environment={_systemd_quote(f'PATH={_service_path(home)}')}\n"
            "Restart=always\n"
            "RestartSec=2\n\n"
            "[Install]\n"
            "WantedBy=default.target\n"
        )
        unit_path.write_text(unit_text, encoding="utf-8")
        _run_service_command(["systemctl", "--user", "daemon-reload"])
        _run_service_command(["systemctl", "--user", "enable", SYSTEMD_UNIT_NAME])
        _run_service_command(["systemctl", "--user", "restart", SYSTEMD_UNIT_NAME])
        return str(unit_path)

    return None


def _systemd_quote(value: str, *, exec_arg: bool = False) -> str:
    value = value.replace("\\", "\\\\").replace('"', '\\"').replace("%", "%%").replace("\n", "\\n")
    if exec_arg:
        value = value.replace("$", "$$")
    return f'"{value}"'


def _uninstall_daemon_service(home: Path, *, dry_run: bool = False) -> Optional[str]:
    sys_name = platform.system()
    if sys_name == "Darwin":
        plist_path = home / "Library" / "LaunchAgents" / f"{DAEMON_LAUNCH_AGENT_LABEL}.plist"
        if not plist_path.exists():
            return None
        if not dry_run:
            subprocess.run(["launchctl", "unload", str(plist_path)], capture_output=True, check=False)
            plist_path.unlink(missing_ok=True)
        return str(plist_path)

    if sys_name == "Linux":
        unit_path = home / ".config" / "systemd" / "user" / SYSTEMD_UNIT_NAME
        if not unit_path.exists():
            return None
        if not dry_run:
            if shutil.which("systemctl"):
                subprocess.run(["systemctl", "--user", "disable", "--now", SYSTEMD_UNIT_NAME], capture_output=True, check=False)
            unit_path.unlink(missing_ok=True)
            if shutil.which("systemctl"):
                subprocess.run(["systemctl", "--user", "daemon-reload"], capture_output=True, check=False)
        return str(unit_path)

    return None


def is_agent_installed(spec: AgentSpec, *, home: Optional[Path] = None) -> bool:
    h = home or Path.home()
    root = repo_root()
    if spec.install_kind == "antigravity-plugin":
        p = h / ".gemini" / "config" / "plugins" / "delta"
        return p.is_symlink() and p.resolve() == root.resolve()
    if spec.install_kind == "codex":
        toml = Path(spec.mcp_config_path or str(h / ".codex" / "config.toml"))
        if not toml.is_file():
            return False
        try:
            return "[mcp_servers.delta]" in toml.read_text(encoding="utf-8")
        except (OSError, UnicodeError):
            return False
    if spec.mcp_config_path:
        p = Path(spec.mcp_config_path)
        if not p.is_file():
            return False
        if spec.config_format == "toml":
            return f"[{spec.mcp_key}.delta]" in p.read_text(encoding="utf-8")
        try:
            doc = _read_json_or_jsonc(p)
            return _get_nested(doc, spec.mcp_key, "delta") is not None
        except (DeltaError, OSError, UnicodeError):
            return False
    return False


def _skill_dirs(root: Path) -> List[Path]:
    skills_root = root / "skills"
    if not skills_root.is_dir():
        return []
    return sorted(p for p in skills_root.iterdir() if p.is_dir() and (p / "SKILL.md").is_file())


def install_agent(
    spec: AgentSpec,
    *,
    home: Optional[Path] = None,
    dry_run: bool = False,
    no_service: bool = False,
) -> Dict[str, Any]:
    h = home or Path.home()
    root = repo_root()
    actions: List[str] = []

    if spec.install_kind == "antigravity-plugin":
        dest = h / ".gemini" / "config" / "plugins" / "delta"
        actions.append(f"symlink {dest} -> {root}")
        if not dry_run:
            _ensure_symlink(dest, root)
    elif spec.install_kind == "codex":
        toml_path = Path(spec.mcp_config_path or str(h / ".codex" / "config.toml"))
        hooks_path = toml_path.parent / "hooks.json"
        skills_base = Path(spec.skills_dir or str(h / ".codex" / "skills"))
        skill_sources = _skill_dirs(root)
        actions.extend([f"merge [mcp_servers.delta] in {toml_path}", f"merge hooks in {hooks_path}"])
        for src in skill_sources:
            actions.append(f"symlink skill {skills_base / src.name}")
        if not dry_run:
            _upsert_codex_toml(toml_path, root)
            _merge_codex_hooks(hooks_path, root)
            for src in skill_sources:
                _ensure_symlink(skills_base / src.name, src)
    elif spec.install_kind == "zed":
        cfg_path = Path(spec.mcp_config_path or str(h / ".config" / "zed" / "settings.json"))
        actions.append(f"merge context_servers.delta in {cfg_path}")
        if not dry_run:
            doc = _read_json_or_jsonc(cfg_path)
            _set_nested(doc, "context_servers", "delta", _mcp_server_entry(spec, root))
            atomic_write_json(cfg_path, doc)
        if not no_service:
            svc = _install_zed_service(root, h, dry_run=dry_run)
            if svc:
                actions.append(f"install LaunchAgent {svc}")
    elif spec.install_kind in ("json-mcp", "custom") and spec.mcp_config_path:
        cfg_path = Path(spec.mcp_config_path)
        actions.append(f"merge {spec.mcp_key}.delta in {cfg_path}")
        if not dry_run:
            doc = _read_json_or_jsonc(cfg_path)
            _set_nested(doc, spec.mcp_key, "delta", _mcp_server_entry(spec, root))
            atomic_write_json(cfg_path, doc)
        if spec.skills_dir:
            skills_base = Path(spec.skills_dir)
            for src in _skill_dirs(root):
                skill_dest = skills_base / src.name
                actions.append(f"symlink skill {skill_dest}")
                if not dry_run:
                    _ensure_symlink(skill_dest, src)
    elif spec.install_kind == "manual-mcp":
        actions.append(
            f"manual MCP setup: point {spec.display_name} at `{sys.executable or '/usr/bin/python3'} {root / 'bin' / 'delta-mcp'}`"
        )

    return {"agent": spec.name, "actions": actions, "dry_run": dry_run}


def uninstall_agent(
    spec: AgentSpec,
    *,
    home: Optional[Path] = None,
    dry_run: bool = False,
) -> Dict[str, Any]:
    h = home or Path.home()
    root = repo_root()
    actions: List[str] = []

    if spec.install_kind == "antigravity-plugin":
        dest = h / ".gemini" / "config" / "plugins" / "delta"
        if dest.is_symlink():
            actions.append(f"remove symlink {dest}")
            if not dry_run:
                dest.unlink()
    elif spec.install_kind == "codex":
        toml_path = Path(spec.mcp_config_path or str(h / ".codex" / "config.toml"))
        hooks_path = toml_path.parent / "hooks.json"
        skills_base = Path(spec.skills_dir or str(h / ".codex" / "skills"))
        actions.extend([f"remove [mcp_servers.delta] from {toml_path}", f"remove hooks from {hooks_path}"])
        if not dry_run:
            _remove_codex_toml(toml_path)
            _remove_codex_hooks(hooks_path)
            for src in _skill_dirs(root):
                sdest = skills_base / src.name
                if sdest.is_symlink():
                    sdest.unlink()
    elif spec.install_kind == "zed":
        cfg_path = Path(spec.mcp_config_path or str(h / ".config" / "zed" / "settings.json"))
        if cfg_path.is_file():
            actions.append(f"remove context_servers.delta from {cfg_path}")
            if not dry_run:
                doc = _read_json_or_jsonc(cfg_path)
                if _del_nested(doc, "context_servers", "delta"):
                    atomic_write_json(cfg_path, doc)
        svc = _uninstall_zed_service(h, dry_run=dry_run)
        if svc:
            actions.append(f"uninstall LaunchAgent {svc}")
    elif spec.install_kind in ("json-mcp", "custom") and spec.mcp_config_path:
        cfg_path = Path(spec.mcp_config_path)
        if cfg_path.is_file():
            actions.append(f"remove {spec.mcp_key}.delta from {cfg_path}")
            if not dry_run:
                doc = _read_json_or_jsonc(cfg_path)
                if _del_nested(doc, spec.mcp_key, "delta"):
                    atomic_write_json(cfg_path, doc)
        if spec.skills_dir:
            skills_base = Path(spec.skills_dir)
            for src in _skill_dirs(root):
                skill_dest = skills_base / src.name
                if skill_dest.is_symlink():
                    actions.append(f"remove symlink {skill_dest}")
                    if not dry_run:
                        skill_dest.unlink()

    return {"agent": spec.name, "actions": actions, "dry_run": dry_run}


def install_cli_symlink(*, home: Optional[Path] = None, dry_run: bool = False) -> Path:
    h = home or Path.home()
    dest = h / ".local" / "bin" / "delta-agent"
    target = repo_root() / "bin" / "delta-agent"
    if not dry_run:
        _ensure_symlink(dest, target)
    return dest


def run_doctor(*, home: Optional[Path] = None) -> Dict[str, Any]:
    h = home or Path.home()
    report: Dict[str, Any] = {"ok": True}
    try:
        report["delta_bin"] = find_delta_bin()
        report["contract"] = check_contract()
    except DeltaError as exc:
        report["ok"] = False
        report["delta_error"] = str(exc)

    try:
        orgs = org_list()
        report["organizations"] = orgs
        report["current_organization"] = next((o for o in orgs if o.get("current")), None)
    except DeltaError as exc:
        report["org_error"] = str(exc)

    report["zstd_bin"] = find_zstd_bin()
    report["zed_db_path"] = default_zed_db_path()
    report["global_config"] = load_global_config()
    report["agents"] = detect_agents(home=h, installed_checker=lambda s: is_agent_installed(s, home=h))
    sessions = list_sessions()
    report["supervisor_pid"] = supervisor_pid()
    report["supervisor_alive"] = is_supervisor_alive()
    report["active_bridges"] = [
        {"session_key": s.session_key, "mode": s.mode, "thread_id": s.thread_id, "bridge_pid": s.bridge_pid}
        for s in sessions
        if is_pid_alive(s.bridge_pid)
    ]
    return report


def default_selected_agents(detected_items: List[Dict[str, Any]]) -> List[str]:
    """Return agent names pre-selected by default from `detect_agents()` results."""
    excluded = {"claude-code", "chatgpt-dots"}
    return [
        str(item["name"])
        for item in detected_items
        if item.get("detected") and item.get("name") not in excluded
    ]


def _run_install(args: argparse.Namespace, home: Path) -> int:
    ui = InstallUI()
    catalog = {spec.name: spec for spec in all_agents(home=home)}
    interactive = not (args.agents or args.all or args.yes or args.json) and sys.stdin.isatty()

    def error(message: str, code: int = 2) -> int:
        if args.json:
            print(json.dumps({"ok": False, "error": message}, indent=2))
        else:
            print(f"Delta setup: {message}", file=sys.stderr)
        return code

    if args.agents:
        names = list(dict.fromkeys(args.agents))
        unknown = [name for name in names if name not in catalog]
        if unknown:
            return error(f"Unknown agent: {', '.join(unknown)}. Choose from: {', '.join(catalog)}.")
    else:
        detected = detect_agents(home=home, installed_checker=lambda spec: is_agent_installed(spec, home=home))
        candidates = [item for item in detected if item["detected"]]
        if not candidates:
            return error("No supported agents found. Install an agent first, or pass its name to configure it explicitly.")
        if args.all:
            names = [item["name"] for item in candidates]
        elif interactive:
            names = ui.choose(candidates, default_selected_agents(candidates))
        elif args.yes or args.dry_run:
            names = default_selected_agents(candidates)
        else:
            return error("No interactive terminal. Name the agents to connect, or use --all --yes.")
    if not names:
        if interactive:
            print("\n  Setup cancelled. No agent settings changed.\n")
            return 0
        return error("No agents selected. Name the agents to connect, or use --all --yes.")

    def configure(spec: AgentSpec, *, preview: bool) -> Dict[str, Any]:
        status = "planned" if preview else "configured"
        result = {
            "agent": spec.name,
            "display_name": spec.display_name,
            "actions": [],
            "dry_run": preview,
            "status": "manual" if spec.install_kind == "manual-mcp" else status,
        }
        try:
            result.update(install_agent(spec, home=home, dry_run=preview, no_service=args.no_service))
        except (DeltaError, OSError, UnicodeError, subprocess.SubprocessError) as exc:
            result.update(status="failed", error=str(exc))
        return result

    targets = [catalog[name] for name in names]
    plan_service = None
    if not args.no_service and any(spec.install_kind != "manual-mcp" for spec in targets):
        plan_service = _install_daemon_service(repo_root(), home, dry_run=True)
    if interactive or args.dry_run:
        plan = [configure(spec, preview=True) for spec in targets]
        cli_link = install_cli_symlink(home=home, dry_run=True)
        if args.dry_run and args.json:
            print(json.dumps({
                "ok": True, "cli_symlink": str(cli_link), "installed": plan, "daemon_service": plan_service,
                "supervisor": {"status": "planned" if plan_service else "skipped"},
            }, indent=2))
            return 0
        ui.preview(plan, cli_link, plan_service, home)
        if args.dry_run:
            print("  Preview only. No agent settings changed.\n")
            return 0
        if not ui.confirm():
            print("\n  Setup cancelled. No agent settings changed.\n")
            return 0

    cli_link = install_cli_symlink(home=home, dry_run=True)
    try:
        install_cli_symlink(home=home)
    except OSError as exc:
        return error(f"Could not install the CLI shortcut at {cli_link}: {exc}", code=1)
    installed = [configure(spec, preview=False) for spec in targets]
    ok = not any(entry["status"] == "failed" for entry in installed)
    warnings: List[str] = []
    service: Dict[str, Any] = {"status": "skipped" if args.no_service else "not-needed"}
    if any(entry["status"] == "configured" for entry in installed):
        try:
            find_delta_bin()
        except DeltaError:
            warnings.append("Delta CLI was not found. Install it from delta.dev/docs/cli/get-started, then run `delta auth login`.")
        if not args.no_service:
            if not plan_service:
                service["status"] = "unsupported"
                ok = False
            else:
                service["status"] = "not-running"
                try:
                    _install_daemon_service(repo_root(), home)
                    deadline = time.monotonic() + 3.0
                    while True:
                        pid = supervisor_pid()
                        if pid is not None:
                            service.update(status="running", pid=pid)
                            break
                        if time.monotonic() >= deadline:
                            raise DeltaError("The service manager did not start a ready supervisor.")
                        time.sleep(0.1)
                except (DeltaError, OSError, subprocess.SubprocessError) as exc:
                    service["error"] = str(exc)
                    ok = False

    report = {
        "ok": ok,
        "cli_symlink": str(cli_link),
        "installed": installed,
        "daemon_service": plan_service if plan_service and Path(plan_service).is_file() else None,
        "supervisor": service,
        "warnings": warnings,
    }
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        ui.finish(report, home)
    return 0 if ok else 1


def run_update(*, target_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Fast-forward update the delta-agent-bridge repository via git."""
    root = target_dir or repo_root()
    if not (root / ".git").exists():
        raise DeltaError(f"{root} is not a git checkout; update manually or re-run install.sh.")
    before = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "--short", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()
    pull = subprocess.run(
        ["git", "-C", str(root), "pull", "--ff-only"],
        capture_output=True,
        text=True,
        check=False,
    )
    if pull.returncode != 0:
        detail = pull.stderr.strip() or pull.stdout.strip() or f"exit {pull.returncode}"
        raise DeltaError(f"git pull failed: {detail}")
    after = subprocess.run(
        ["git", "-C", str(root), "rev-parse", "--short", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    ).stdout.strip()
    return {
        "repo": str(root),
        "before": before,
        "after": after,
        "updated": before != after,
        "output": pull.stdout.strip(),
    }


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="delta-agent", description="Discover, install, and manage Delta agent integrations.")
    sub = parser.add_subparsers(dest="command", required=True)

    p_detect = sub.add_parser("detect", help="Detect installed coding agents and Delta bridge status")
    p_detect.add_argument("--json", action="store_true", help="Output JSON")

    p_install = sub.add_parser("install", help="Install Delta bridge for detected or named agents")
    p_install.add_argument("agents", nargs="*", help="Agent names (e.g. antigravity codex zed)")
    p_install.add_argument("--all", action="store_true", help="Install for all detected agents")
    p_install.add_argument("--yes", "-y", action="store_true", help="Skip interactive confirmation")
    p_install.add_argument("--dry-run", action="store_true", help="Preview changes without writing")
    p_install.add_argument("--no-service", action="store_true", help="Skip both the supervisor service and Zed watcher")
    p_install.add_argument("--json", action="store_true", help="Output JSON")

    p_uninstall = sub.add_parser("uninstall", help="Uninstall Delta bridge entries for named or all agents")
    p_uninstall.add_argument("agents", nargs="*")
    p_uninstall.add_argument("--all", action="store_true")
    p_uninstall.add_argument("--dry-run", action="store_true")
    p_uninstall.add_argument("--json", action="store_true")

    p_reg = sub.add_parser("register", help="Register a custom coding agent dynamically")
    p_reg.add_argument("name", help="Agent identifier (e.g. my-agent)")
    p_reg.add_argument("--mcp-config", required=True, help="Path to the agent's MCP config file")
    p_reg.add_argument("--mcp-key", default="mcpServers", help="Dotted JSON key for MCP servers (default: mcpServers)")
    p_reg.add_argument("--format", default="json", choices=["json", "toml"])
    p_reg.add_argument("--skills-dir", help="Optional skills directory")
    p_reg.add_argument("--transcript-glob", help="Optional transcript glob")
    p_reg.add_argument("--source", help="Delta --source name (defaults to agent name)")
    p_reg.add_argument("--display-name", help="Human-readable display name")
    p_reg.add_argument("--json", action="store_true")

    p_doc = sub.add_parser("doctor", help="Verify Delta CLI, contract, orgs, zstd, and installed agents")
    p_doc.add_argument("--json", action="store_true")

    p_upd = sub.add_parser("update", help="Update delta-agent-bridge via git pull --ff-only")
    p_upd.add_argument("--json", action="store_true")

    p_zed = sub.add_parser("watch-zed", help="Run read-only Zed threads.db watcher")
    p_zed.add_argument("--once", action="store_true", help="Sync once and exit")
    p_zed.add_argument("--backfill", action="store_true", help="Also export pre-existing Zed threads on first run")
    p_zed.add_argument("--poll-seconds", type=float, default=3.0)
    p_zed.add_argument("--db-path", help="Override path to Zed threads.db")

    p_srv = sub.add_parser("serve", help="Run persistent delta-bridge supervisor daemon")
    p_srv.add_argument("--once", action="store_true", help="Reconcile active sessions once and exit")
    p_srv.add_argument("--poll-seconds", type=float, default=1.0)

    args = parser.parse_args(argv)
    home = Path.home()

    if args.command == "detect":
        items = detect_agents(home=home, installed_checker=lambda s: is_agent_installed(s, home=home))
        if args.json:
            print(json.dumps({"agents": items}, indent=2))
        else:
            for item in items:
                tag = "[installed]" if item["installed"] else ("[detected]" if item["detected"] else "[not found]")
                print(f"{item['name']:14s} {tag:12s} {item['tier']:15s} {item['reason']}")
        return 0

    if args.command == "install":
        return _run_install(args, home)

    if args.command == "uninstall":
        catalog = {a.name: a for a in all_agents(home=home)}
        if args.all:
            targets = list(catalog.values())
        else:
            targets = [catalog[n] for n in args.agents if n in catalog]
        results = [uninstall_agent(spec, home=home, dry_run=args.dry_run) for spec in targets]
        remaining_installed = [
            s
            for s in catalog.values()
            if (not args.dry_run or s not in targets) and is_agent_installed(s, home=home)
        ]
        daemon_removed: Optional[str] = None
        if args.all or not remaining_installed:
            daemon_removed = _uninstall_daemon_service(home, dry_run=args.dry_run)
        if args.json:
            print(json.dumps({"uninstalled": results, "daemon_service": daemon_removed}, indent=2))
        else:
            for r in results:
                if r["actions"]:
                    print(f"  - {r['agent']:14s} {', '.join(r['actions'])}")
            if daemon_removed:
                print(f"  - {'supervisor':14s} uninstall daemon service {daemon_removed}")
        return 0

    if args.command == "register":
        spec = register_custom_agent(
            name=args.name,
            mcp_config=args.mcp_config,
            mcp_key=args.mcp_key,
            config_format=args.format,
            skills_dir=args.skills_dir,
            transcript_glob=args.transcript_glob,
            source=args.source,
            display_name=args.display_name,
        )
        if args.json:
            print(json.dumps(spec.to_dict(), indent=2))
        else:
            print(f"Registered custom agent '{spec.name}' ({spec.mcp_config_path}). Run `delta-agent install {spec.name}`.")
        return 0

    if args.command == "doctor":
        rep = run_doctor(home=home)
        if args.json:
            print(json.dumps(rep, indent=2))
        else:
            delta_tag = "[ok]" if rep.get("delta_bin") else "[missing]"
            print(f"Delta CLI:  {delta_tag:9s} {rep.get('delta_bin') or rep.get('delta_error')}")
            if "contract" in rep:
                print(f"Contract:   [ok]      min={rep['contract']['min']} max={rep['contract']['max']}")
            if rep.get("current_organization"):
                org = rep["current_organization"]
                print(f"Org:        [ok]      {org.get('name')} ({org.get('id')})")
            elif rep.get("org_error"):
                print(f"Org:        [missing] {rep['org_error']}")
            zstd_tag = "[ok]" if rep.get("zstd_bin") else "[missing]"
            print(f"Zstd:       {zstd_tag:9s} {rep.get('zstd_bin') or 'not found (needed for Zed zstd blobs)'}")
            zed_tag = "[ok]" if rep.get("zed_db_path") else "[missing]"
            print(f"Zed DB:     {zed_tag:9s} {rep.get('zed_db_path') or 'not found'}")
            installed_names = [a["name"] for a in rep.get("agents", []) if a.get("installed")]
            print(f"Installed:  {', '.join(installed_names) if installed_names else 'none'}")
            sup_line = (
                f"[ok]      pid={rep.get('supervisor_pid')}"
                if rep.get("supervisor_alive")
                else "[stopped] run `delta-agent install` or `delta-agent serve`"
            )
            print(f"Supervisor: {sup_line}")
            print(f"Bridges:    {len(rep.get('active_bridges') or [])} running")
        return 0 if rep.get("ok") else 1

    if args.command == "update":
        try:
            res = run_update()
        except DeltaError as exc:
            if args.json:
                print(json.dumps({"error": str(exc)}, indent=2))
            else:
                print(f"error: {exc}", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps(res, indent=2))
        else:
            status = f"updated {res['before']} -> {res['after']}" if res["updated"] else f"up to date ({res['after']})"
            print(f"delta-agent-bridge: {status}")
        return 0

    if args.command == "watch-zed":
        return run_zed_watcher(
            db_path=args.db_path,
            poll_seconds=args.poll_seconds,
            once=args.once,
            backfill=args.backfill,
        )

    if args.command == "serve":
        return BridgeSupervisor().run(poll_seconds=args.poll_seconds, once=args.once)

    return 1
