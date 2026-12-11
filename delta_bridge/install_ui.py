"""Terminal presentation for the Delta installer."""

from __future__ import annotations

import os
import platform
import select
import shlex
import shutil
import sys
import termios
import textwrap
import tty
from pathlib import Path
from typing import Any, Dict, List, Optional


class InstallUI:
    def __init__(self) -> None:
        self.terminal = sys.stdout.isatty() and os.environ.get("TERM", "") not in ("dumb", "")
        self.color = self.terminal and "NO_COLOR" not in os.environ

    def style(self, text: str, code: str) -> str:
        return f"\033[{code}m{text}\033[0m" if self.color else text

    def heading(self, title: str) -> None:
        print(f"\n  {self.style('DELTA', '1;36')}  {title}")
        print(f"  {self.style('─' * 38 if self.color else '-' * 38, '2')}")

    def _agent_line(self, agent: Dict[str, Any]) -> str:
        if agent.get("install_kind") == "manual-mcp":
            return f"{agent['display_name']}  ·  Manual MCP setup"
        status = "Already connected" if agent["installed"] else "Detected"
        capability = {
            "full-hooks": "MCP + hooks",
            "db-watcher+mcp": "MCP + watcher" if platform.system() == "Darwin" else "MCP",
            "mcp+skill": "MCP",
        }.get(agent["tier"], "MCP")
        return f"{agent['display_name']}  ·  {status}  ·  {capability}"

    def choose(self, agents: List[Dict[str, Any]], defaults: List[str]) -> List[str]:
        self.heading("Connect your coding agents")
        count = len(agents)
        print(f"  {count} {'agent' if count == 1 else 'agents'} found on this machine.\n")
        checked = [agent["name"] in defaults for agent in agents]
        width, height = shutil.get_terminal_size()
        try:
            if self.terminal and width >= 46 and count + 8 < height:
                checked = self._checkboxes(agents, checked, width)
            else:
                checked = self._numbered(agents, checked)
        except (EOFError, KeyboardInterrupt):
            return []
        return [agent["name"] for agent, selected in zip(agents, checked) if selected]

    def _checkboxes(self, agents: List[Dict[str, Any]], checked: List[bool], width: int) -> List[bool]:
        try:
            fd = sys.stdin.fileno()
            original = termios.tcgetattr(fd)
            tty.setcbreak(fd)
        except (OSError, ValueError, termios.error):
            return self._numbered(agents, checked)

        cursor = 0
        print("  ↑↓ move   Space select   A all   Enter continue   Q cancel\n")
        try:
            for _ in agents:
                print()
            while True:
                sys.stdout.write(f"\033[{len(agents)}A")
                for idx, agent in enumerate(agents):
                    marker = self.style("›", "1;36") if idx == cursor else " "
                    box = self.style("[x]", "1;36") if checked[idx] else "[ ]"
                    text = textwrap.shorten(self._agent_line(agent), width=width - 10, placeholder="…")
                    sys.stdout.write(f"\r\033[2K  {marker} {box} {text}\n")
                sys.stdout.flush()

                key = os.read(fd, 1)
                if key in (b"\r", b"\n"):
                    return checked
                if key in (b"", b"q", b"Q", b"\x04"):
                    return []
                if key == b"\x1b":
                    tail = b""
                    while len(tail) < 2 and select.select([fd], [], [], 0.05)[0]:
                        part = os.read(fd, 1)
                        if not part:
                            break
                        tail += part
                    if not tail:
                        return []
                    key = tail
                if key in (b"[A", b"OA", b"k", b"K"):
                    cursor = (cursor - 1) % len(agents)
                elif key in (b"[B", b"OB", b"j", b"J"):
                    cursor = (cursor + 1) % len(agents)
                elif key == b" ":
                    checked[cursor] = not checked[cursor]
                elif key in (b"a", b"A"):
                    checked = [not all(checked)] * len(agents)
        finally:
            termios.tcsetattr(fd, termios.TCSADRAIN, original)

    def _numbered(self, agents: List[Dict[str, Any]], checked: List[bool]) -> List[bool]:
        for idx, agent in enumerate(agents, 1):
            box = "[x]" if checked[idx - 1] else "[ ]"
            print(f"  {idx:2}. {box} {self._agent_line(agent)}")
        while True:
            raw = input("\n  Choose numbers (e.g. 1,3), A for all, Q to cancel, or Enter for defaults: ").strip().lower()
            if raw == "q":
                return []
            if raw == "a":
                return [True] * len(agents)
            if not raw:
                return checked
            choices = [value.strip() for value in raw.split(",")]
            valid = {str(idx) for idx in range(1, len(agents) + 1)}
            if all(value in valid for value in choices):
                return [str(idx) in choices for idx in range(1, len(agents) + 1)]
            print("  Enter the numbers shown in the list.")

    def preview(self, results: List[Dict[str, Any]], cli_link: Path, service: Optional[str], home: Path) -> None:
        self.heading("Review setup")
        for entry in results:
            print(f"\n  {self.style(entry['display_name'], '1')}")
            for action in entry["actions"]:
                print(f"    {self._shorten_path(action, home)}")
        print(f"\n  CLI         {self._shorten_path(str(cli_link), home)}")
        if service:
            print(f"  Supervisor  {self._shorten_path(service, home)}")
        print()

    def confirm(self) -> bool:
        try:
            return input("  Apply these changes? [y/N] ").strip().lower() in ("y", "yes")
        except (EOFError, KeyboardInterrupt):
            return False

    def finish(self, report: Dict[str, Any], home: Path) -> None:
        service = report["supervisor"]
        warnings = report["warnings"]
        needs_attention = not report["ok"] or warnings or any(
            entry["status"] == "manual" for entry in report["installed"]
        )
        self.heading("Setup needs attention" if needs_attention else "Setup complete")
        for entry in report["installed"]:
            status = entry["status"]
            label, tone = {
                "configured": ("Configured", "32"),
                "manual": ("Manual step", "33"),
                "failed": ("Failed", "31"),
            }[status]
            print(f"  {self.style(f'{label:<11}', tone)}  {entry['display_name']}")
            if status == "manual":
                for action in entry["actions"]:
                    print(f"               {self._shorten_path(action, home)}")
            if entry.get("error"):
                print(f"               {self._shorten_path(entry['error'], home)}")
        if report["cli_symlink"]:
            print(f"  {'CLI':<11}  {self._shorten_path(report['cli_symlink'], home)}")
        status = {
            "running": "Running",
            "skipped": "Skipped (--no-service)",
            "not-needed": "Not installed (no automatic integrations configured)",
            "unsupported": "Automatic service setup is unavailable on this platform",
            "not-running": "Not running",
        }[service["status"]]
        print(f"  {'Supervisor':<11}  {status}")
        if service.get("error"):
            print(f"               {self._shorten_path(service['error'], home)}")
        if warnings:
            print()
            for warning in warnings:
                print(f"  {self.style('Note:', '33')} {warning}")
        if report["cli_symlink"]:
            link = Path(report["cli_symlink"])
            on_path = str(link.parent) in os.get_exec_path()
            cli = "delta-agent" if on_path else shlex.quote(str(link))
            if not on_path:
                print(f"\n  Add {self._shorten_path(str(link.parent), home)} to PATH for the `delta-agent` shortcut.")
            if service["status"] in ("not-running", "unsupported"):
                print(f"  Start the supervisor manually with `{cli} serve`.")
            if any(entry["status"] == "configured" for entry in report["installed"]):
                print("  Restart or reopen the selected agents, then run /delta when you're ready to connect a thread.")
            print(f"  Check setup any time with `{cli} doctor`.")
        print()

    @staticmethod
    def _shorten_path(value: str, home: Path) -> str:
        return value.replace(f"{home}/", "~/")
