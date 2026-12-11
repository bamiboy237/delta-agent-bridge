"""Installer flows through the CLI and bootstrap."""

from __future__ import annotations

import io
import json
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from delta_bridge.cli import DeltaError
from delta_bridge.installer import main


ROOT = Path(__file__).resolve().parent.parent


class TestInstallFlow(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.home = Path(directory.name) / "home"
        self.home.mkdir()
        self.codex = self.home / "codex-profile"
        self.data = self.home / "data"
        self.env = {
            "HOME": str(self.home),
            "CODEX_HOME": str(self.codex),
            "DELTA_BRIDGE_DATA": str(self.data),
        }

    def run_json(self, *args: str):
        with patch.dict(os.environ, self.env), redirect_stdout(io.StringIO()) as stdout:
            status = main(["install", "--json", *args])
        return status, json.loads(stdout.getvalue())

    def test_dry_run_leaves_home_untouched(self) -> None:
        status, result = self.run_json("codex", "--dry-run", "--no-service")
        self.assertEqual(status, 0)
        self.assertEqual(result["installed"][0]["agent"], "codex")
        self.assertEqual(result["installed"][0]["status"], "planned")
        self.assertTrue(result["installed"][0]["dry_run"])
        self.assertEqual(list(self.home.iterdir()), [])

    def test_no_terminal_does_not_select_agents_without_consent(self) -> None:
        self.codex.mkdir()
        proc = subprocess.run(
            ["sh", "install.sh"],
            cwd=ROOT,
            env={**os.environ, **self.env},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 2, proc.stderr)
        self.assertIn("No interactive terminal", proc.stderr)
        self.assertEqual(list(self.home.iterdir()), [self.codex])
        self.assertEqual(list(self.codex.iterdir()), [])

    def test_bootstrap_json_uses_custom_codex_home_and_is_idempotent(self) -> None:
        self.codex.mkdir()
        config = self.codex / "config.toml"
        config.write_text('model = "existing"\n', encoding="utf-8")
        skill = self.codex / "skills" / "delta"
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text("User's original skill\n", encoding="utf-8")

        snapshots = []
        for _ in range(2):
            proc = subprocess.run(
                ["sh", "install.sh", "codex", "--no-service", "--json"],
                cwd=ROOT,
                env={**os.environ, **self.env, "PATH": "/usr/bin:/bin"},
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)
            result = json.loads(proc.stdout)
            self.assertEqual(result["installed"][0]["status"], "configured")
            self.assertEqual(result["supervisor"], {"status": "skipped"})
            snapshots.append((config.read_text(), (self.codex / "hooks.json").read_text()))

        self.assertFalse((self.home / ".codex").exists())
        self.assertEqual(snapshots[0], snapshots[1])
        self.assertIn('model = "existing"', snapshots[1][0])
        self.assertTrue(skill.is_symlink())
        backups = list((self.data / "backups").glob("delta-*"))
        self.assertEqual(len(backups), 1)
        self.assertEqual((backups[0] / "SKILL.md").read_text(), "User's original skill\n")

    def test_activation_failure_reports_configured_agents_and_failed_service(self) -> None:
        with patch("delta_bridge.installer._install_daemon_service") as install_service:
            install_service.side_effect = [
                str(self.home / "supervisor.service"),
                DeltaError("User service manager is unavailable."),
            ]
            status, report = self.run_json("codex")
        self.assertEqual(status, 1)
        self.assertEqual(report["installed"][0]["status"], "configured")
        self.assertEqual(report["supervisor"], {
            "status": "not-running",
            "error": "User service manager is unavailable.",
        })
        self.assertTrue((self.codex / "config.toml").exists())

    def test_running_supervisor_requires_a_reported_pid(self) -> None:
        with patch("delta_bridge.installer._install_daemon_service", return_value="service"), patch(
            "delta_bridge.installer.supervisor_pid", side_effect=[None, 1234]
        ), patch("delta_bridge.installer.time.sleep"):
            status, report = self.run_json("codex")
        self.assertEqual(status, 0)
        self.assertEqual(report["supervisor"], {"status": "running", "pid": 1234})

    def test_invalid_agent_config_is_preserved_and_other_agent_can_install(self) -> None:
        config = self.home / ".cursor" / "mcp.json"
        config.parent.mkdir()
        config.write_text('{"mcpServers": ["keep this"]}', encoding="utf-8")
        status, report = self.run_json("cursor", "codex", "--no-service")
        self.assertEqual(status, 1)
        self.assertEqual([entry["status"] for entry in report["installed"]], ["failed", "configured"])
        self.assertEqual(config.read_text(), '{"mcpServers": ["keep this"]}')


if __name__ == "__main__":
    unittest.main()
