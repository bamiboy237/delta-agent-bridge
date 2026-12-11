"""Agent catalog, auto-detection, and dynamic custom agent registration."""

from __future__ import annotations

import os
import shutil
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional

from .config import data_dir
from .state import atomic_write_json, read_json


@dataclass
class AgentSpec:
    name: str
    display_name: str
    tier: str  # full-hooks | db-watcher+mcp | mcp+skill | custom
    install_kind: str  # antigravity-plugin | codex | zed | json-mcp | custom
    mcp_config_path: Optional[str] = None
    mcp_key: str = "mcpServers"
    config_format: str = "json"
    skills_dir: Optional[str] = None
    transcript_glob: Optional[str] = None
    source: Optional[str] = None
    detect_paths: Optional[List[str]] = None
    detect_bins: Optional[List[str]] = None
    note: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)


def builtin_agents(home: Optional[Path] = None) -> List[AgentSpec]:
    h = home or Path.home()
    codex_home = Path(os.environ["CODEX_HOME"]).expanduser() if os.environ.get("CODEX_HOME") else h / ".codex"
    return [
        AgentSpec(
            name="antigravity",
            display_name="Antigravity",
            tier="full-hooks",
            install_kind="antigravity-plugin",
            mcp_config_path=str(h / ".gemini" / "config" / "plugins" / "delta"),
            skills_dir=str(h / ".gemini" / "config" / "plugins" / "delta" / "skills"),
            source="antigravity",
            detect_paths=[
                str(h / ".gemini" / "antigravity"),
                str(h / ".gemini" / "config" / "plugins" / "delta"),
                "/Applications/Antigravity.app",
                str(h / "Applications" / "Antigravity.app"),
            ],
            detect_bins=["agy"],
        ),
        AgentSpec(
            name="codex",
            display_name="OpenAI Codex CLI",
            tier="full-hooks",
            install_kind="codex",
            mcp_config_path=str(codex_home / "config.toml"),
            mcp_key="mcp_servers",
            config_format="toml",
            skills_dir=str(codex_home / "skills"),
            transcript_glob=str(codex_home / "sessions" / "**" / "*.jsonl"),
            source="codex",
            detect_paths=[str(codex_home)],
            detect_bins=["codex"],
        ),
        AgentSpec(
            name="zed",
            display_name="Zed",
            tier="db-watcher+mcp",
            install_kind="zed",
            mcp_config_path=str(h / ".config" / "zed" / "settings.json"),
            mcp_key="context_servers",
            config_format="json",
            source="zed",
            detect_paths=[
                str(h / ".config" / "zed"),
                str(h / "Library" / "Application Support" / "Zed"),
                "/Applications/Zed.app",
            ],
            detect_bins=["zed"],
        ),
        AgentSpec(
            name="cursor",
            display_name="Cursor",
            tier="mcp+skill",
            install_kind="json-mcp",
            mcp_config_path=str(h / ".cursor" / "mcp.json"),
            mcp_key="mcpServers",
            skills_dir=str(h / ".cursor" / "skills"),
            source="cursor",
            detect_paths=[str(h / ".cursor"), "/Applications/Cursor.app"],
            detect_bins=["cursor"],
        ),
        AgentSpec(
            name="windsurf",
            display_name="Windsurf",
            tier="mcp+skill",
            install_kind="json-mcp",
            mcp_config_path=str(h / ".codeium" / "windsurf" / "mcp_config.json"),
            mcp_key="mcpServers",
            source="windsurf",
            detect_paths=[str(h / ".codeium" / "windsurf"), "/Applications/Windsurf.app"],
        ),
        AgentSpec(
            name="gemini-cli",
            display_name="Gemini CLI",
            tier="mcp+skill",
            install_kind="json-mcp",
            mcp_config_path=str(h / ".gemini" / "settings.json"),
            mcp_key="mcpServers",
            skills_dir=str(h / ".gemini" / "skills"),
            source="gemini-cli",
            detect_paths=[str(h / ".gemini" / "settings.json")],
            detect_bins=["gemini"],
        ),
        AgentSpec(
            name="opencode",
            display_name="OpenCode",
            tier="mcp+skill",
            install_kind="json-mcp",
            mcp_config_path=str(h / ".config" / "opencode" / "opencode.json"),
            mcp_key="mcp",
            source="opencode",
            detect_paths=[str(h / ".config" / "opencode")],
            detect_bins=["opencode"],
        ),
        AgentSpec(
            name="claude-code",
            display_name="Claude Code",
            tier="mcp+skill",
            install_kind="json-mcp",
            mcp_config_path=str(h / ".claude.json"),
            mcp_key="mcpServers",
            skills_dir=str(h / ".claude" / "skills"),
            source="claude-code",
            detect_paths=[str(h / ".claude"), str(h / ".claude.json")],
            detect_bins=["claude"],
            note="Official zed-industries/delta-claude plugin recommended for full Claude Code hooks.",
        ),
        AgentSpec(
            name="chatgpt-dots",
            display_name="ChatGPT Desktop / Dots",
            tier="mcp+skill",
            install_kind="manual-mcp",
            source="chatgpt-dots",
            detect_paths=["/Applications/ChatGPT.app", str(h / "Library" / "Application Support" / "com.openai.chat")],
            note="Point your Dot's MCP or terminal tool at `delta-mcp` (use `post_thread_update` to write back).",
        ),
    ]


def registry_path() -> Path:
    return data_dir(create=False) / "registry.json"


def load_custom_agents() -> List[AgentSpec]:
    raw = read_json(registry_path(), {})
    if not isinstance(raw, dict):
        return []
    agents: List[AgentSpec] = []
    for name, item in raw.items():
        if not isinstance(item, dict):
            continue
        agents.append(
            AgentSpec(
                name=str(item.get("name") or name),
                display_name=str(item.get("display_name") or name),
                tier=str(item.get("tier") or "custom"),
                install_kind="custom",
                mcp_config_path=item.get("mcp_config_path"),
                mcp_key=str(item.get("mcp_key") or "mcpServers"),
                config_format=str(item.get("config_format") or "json"),
                skills_dir=item.get("skills_dir"),
                transcript_glob=item.get("transcript_glob"),
                source=str(item.get("source") or name),
                detect_paths=[str(item["mcp_config_path"])] if item.get("mcp_config_path") else [],
            )
        )
    return agents


def all_agents(home: Optional[Path] = None) -> List[AgentSpec]:
    by_name: Dict[str, AgentSpec] = {a.name: a for a in builtin_agents(home=home)}
    for custom in load_custom_agents():
        by_name[custom.name] = custom
    return list(by_name.values())


def register_custom_agent(
    *,
    name: str,
    mcp_config: str,
    mcp_key: str = "mcpServers",
    config_format: str = "json",
    skills_dir: Optional[str] = None,
    transcript_glob: Optional[str] = None,
    source: Optional[str] = None,
    display_name: Optional[str] = None,
) -> AgentSpec:
    path = registry_path()
    data = read_json(path, {})
    if not isinstance(data, dict):
        data = {}
    spec = AgentSpec(
        name=name,
        display_name=display_name or name,
        tier="custom",
        install_kind="custom",
        mcp_config_path=os.path.expanduser(mcp_config),
        mcp_key=mcp_key,
        config_format=config_format,
        skills_dir=os.path.expanduser(skills_dir) if skills_dir else None,
        transcript_glob=os.path.expanduser(transcript_glob) if transcript_glob else None,
        source=source or name,
    )
    data[name] = spec.to_dict()
    atomic_write_json(path, data)
    return spec


def _is_agent_detected(spec: AgentSpec) -> Tuple_bool_str:
    for b in spec.detect_bins or []:
        if shutil.which(b):
            return True, f"binary `{b}` found"
    for p in spec.detect_paths or []:
        if os.path.exists(os.path.expanduser(p)):
            return True, f"path `{p}` exists"
    return False, "not detected"


def detect_agents(*, home: Optional[Path] = None, installed_checker: Any = None) -> List[Dict[str, Any]]:
    results: List[Dict[str, Any]] = []
    for spec in all_agents(home=home):
        detected, reason = _is_agent_detected(spec)
        installed = bool(installed_checker(spec)) if installed_checker else False
        results.append(
            {
                "name": spec.name,
                "display_name": spec.display_name,
                "tier": spec.tier,
                "install_kind": spec.install_kind,
                "detected": detected,
                "installed": installed,
                "reason": reason,
                "mcp_config_path": spec.mcp_config_path,
                "skills_dir": spec.skills_dir,
                "note": spec.note,
            }
        )
    return results


# Python 3.9 typing alias compatibility
from typing import Tuple as _Tuple  # noqa: E402

Tuple_bool_str = _Tuple[bool, str]
