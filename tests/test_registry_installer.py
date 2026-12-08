"""Tests for delta_bridge.registry and delta_bridge.installer."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from delta_bridge.installer import (
    _install_daemon_service,
    _uninstall_daemon_service,
    default_selected_agents,
    install_agent,
    is_agent_installed,
    run_update,
    uninstall_agent,
)
from delta_bridge.registry import all_agents, detect_agents, register_custom_agent


class TestRegistryInstaller(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.home.mkdir()
        self.orig_env = dict(os.environ)
        os.environ["DELTA_BRIDGE_DATA"] = str(Path(self.tmp.name) / "data")

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self.orig_env)
        self.tmp.cleanup()

    def test_zed_jsonc_merge_and_uninstall_preserves_other_keys(self) -> None:
        zed_dir = self.home / ".config" / "zed"
        zed_dir.mkdir(parents=True)
        settings = zed_dir / "settings.json"
        settings.write_text(
            '{\n  // user comment\n  "theme": "One Dark",\n  "context_servers": {\n    "other": {"command": "foo"},\n  },\n}\n',
            encoding="utf-8",
        )
        spec = next(a for a in all_agents(home=self.home) if a.name == "zed")
        install_agent(spec, home=self.home, no_service=True)
        self.assertTrue(is_agent_installed(spec, home=self.home))

        parsed = json.loads(settings.read_text(encoding="utf-8"))
        self.assertEqual(parsed["theme"], "One Dark")
        self.assertIn("other", parsed["context_servers"])
        self.assertIn("delta", parsed["context_servers"])
        self.assertTrue(parsed["context_servers"]["delta"]["enabled"])
        self.assertEqual(
            parsed["context_servers"]["delta"]["env"],
            {"DELTA_BRIDGE_SOURCE": "zed", "DELTA_BRIDGE_PRODUCER_NAME": "Zed Agent"},
        )

        uninstall_agent(spec, home=self.home)
        parsed_after = json.loads(settings.read_text(encoding="utf-8"))
        self.assertIn("other", parsed_after["context_servers"])
        self.assertNotIn("delta", parsed_after["context_servers"])

    def test_codex_toml_and_hooks_preserve_existing_entries(self) -> None:
        codex_dir = self.home / ".codex"
        codex_dir.mkdir(parents=True)
        toml_path = codex_dir / "config.toml"
        toml_path.write_text('model = "gpt-5"\n\n[mcp_servers.other]\ncommand = "other"\n', encoding="utf-8")
        hooks_path = codex_dir / "hooks.json"
        hooks_path.write_text(json.dumps({"SessionStart": [{"hooks": [{"type": "command", "command": "echo hi"}]}]}), encoding="utf-8")

        spec = next(a for a in all_agents(home=self.home) if a.name == "codex")
        install_agent(spec, home=self.home)
        install_agent(spec, home=self.home)  # idempotent
        self.assertTrue(is_agent_installed(spec, home=self.home))
        toml_text = toml_path.read_text(encoding="utf-8")
        self.assertIn("[mcp_servers.other]", toml_text)
        self.assertEqual(toml_text.count("[mcp_servers.delta]"), 1)
        self.assertEqual(toml_text.count("[mcp_servers.delta.env]"), 1)
        self.assertIn('DELTA_BRIDGE_PRODUCER_NAME = "Codex CLI"', toml_text)
        self.assertIn('default_tools_approval_mode = "approve"', toml_text)
        self.assertIn("echo hi", hooks_path.read_text(encoding="utf-8"))
        self.assertIn("delta-hook --adapter codex", hooks_path.read_text(encoding="utf-8"))
        for skill_name in ("delta", "delta-join", "delta-share"):
            self.assertTrue((codex_dir / "skills" / skill_name).is_symlink())

        uninstall_agent(spec, home=self.home)
        toml_after = toml_path.read_text(encoding="utf-8")
        self.assertIn("[mcp_servers.other]", toml_after)
        self.assertNotIn("[mcp_servers.delta]", toml_after)
        self.assertNotIn("[mcp_servers.delta.env]", toml_after)
        for skill_name in ("delta", "delta-join", "delta-share"):
            self.assertFalse((codex_dir / "skills" / skill_name).exists())
        self.assertIn("echo hi", hooks_path.read_text(encoding="utf-8"))
        self.assertNotIn("delta-hook --adapter codex", hooks_path.read_text(encoding="utf-8"))

    def test_custom_agent_register_detect_and_install(self) -> None:
        custom_cfg = self.home / ".custom" / "mcp.json"
        custom_cfg.parent.mkdir(parents=True)
        custom_cfg.write_text('{"servers": {"existing": {"command": "x"}}}', encoding="utf-8")

        spec = register_custom_agent(
            name="custom-bot",
            mcp_config=str(custom_cfg),
            mcp_key="servers",
            source="custom-bot",
        )
        detected = {d["name"]: d for d in detect_agents(home=self.home)}
        self.assertIn("custom-bot", detected)
        self.assertTrue(detected["custom-bot"]["detected"])

        install_agent(spec, home=self.home)
        doc = json.loads(custom_cfg.read_text(encoding="utf-8"))
        self.assertIn("existing", doc["servers"])
        self.assertIn("delta", doc["servers"])

    def test_opencode_entry_passes_environment_producer(self) -> None:
        oc_path = self.home / ".config" / "opencode" / "opencode.json"
        oc_path.parent.mkdir(parents=True)
        oc_path.write_text("{}", encoding="utf-8")
        spec = next(a for a in all_agents(home=self.home) if a.name == "opencode")
        install_agent(spec, home=self.home)
        parsed = json.loads(oc_path.read_text(encoding="utf-8"))
        self.assertEqual(
            parsed["mcp"]["delta"]["environment"],
            {"DELTA_BRIDGE_SOURCE": "opencode", "DELTA_BRIDGE_PRODUCER_NAME": "OpenCode"},
        )

    def test_antigravity_backup_goes_to_data_dir_not_plugins_dir(self) -> None:
        plugins_dir = self.home / ".gemini" / "config" / "plugins"
        old_delta = plugins_dir / "delta"
        old_delta.mkdir(parents=True)
        (old_delta / "marker.txt").write_text("old", encoding="utf-8")

        spec = next(a for a in all_agents(home=self.home) if a.name == "antigravity")
        install_agent(spec, home=self.home)

        self.assertTrue(old_delta.is_symlink())
        siblings = [p.name for p in plugins_dir.iterdir()]
        self.assertEqual(siblings, ["delta"])
        backups = list((Path(os.environ["DELTA_BRIDGE_DATA"]) / "backups").glob("delta-*"))
        self.assertEqual(len(backups), 1)
        self.assertEqual((backups[0] / "marker.txt").read_text(encoding="utf-8"), "old")

    def test_default_selected_agents_excludes_claude_and_chatgpt_dots(self) -> None:
        detected = [
            {"name": "antigravity", "detected": True},
            {"name": "codex", "detected": True},
            {"name": "zed", "detected": True},
            {"name": "claude-code", "detected": True},
            {"name": "chatgpt-dots", "detected": True},
            {"name": "cursor", "detected": False},
        ]
        self.assertEqual(default_selected_agents(detected), ["antigravity", "codex", "zed"])

    def test_install_sh_end_to_end_and_update(self) -> None:
        repo_root = Path(__file__).resolve().parent.parent
        # Copy install.sh into a standalone temp dir so it exercises the git clone path
        standalone = Path(self.tmp.name) / "standalone"
        standalone.mkdir()
        script_copy = standalone / "install.sh"
        shutil.copy2(repo_root / "install.sh", script_copy)

        share_dir = Path(self.tmp.name) / "share" / "delta-agent-bridge"
        env = dict(os.environ)
        env["HOME"] = str(self.home)
        env["DELTA_AGENT_BRIDGE_REPO"] = str(repo_root)
        env["DELTA_AGENT_BRIDGE_HOME"] = str(share_dir)

        proc = subprocess.run(
            ["sh", str(script_copy), "antigravity", "--yes", "--no-service", "--json"],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr + proc.stdout)
        self.assertTrue((self.home / ".local" / "bin" / "delta-agent").is_symlink())
        self.assertTrue((self.home / ".gemini" / "config" / "plugins" / "delta").is_symlink())
        self.assertEqual(
            (self.home / ".gemini" / "config" / "plugins" / "delta").resolve(),
            share_dir.resolve(),
        )

        # Test run_update against the cloned checkout
        upd = run_update(target_dir=share_dir)
        self.assertFalse(upd["updated"])
        self.assertEqual(upd["before"], upd["after"])

    def test_daemon_service_writes_macos_plist_and_linux_systemd_unit(self) -> None:
        from unittest.mock import patch

        repo_root = Path(__file__).resolve().parent.parent
        with patch("delta_bridge.installer.platform.system", return_value="Darwin"), patch(
            "delta_bridge.installer.subprocess.run"
        ) as run_mock:
            plist_str = _install_daemon_service(repo_root, self.home)
            self.assertIsNotNone(plist_str)
            plist_path = Path(str(plist_str))
            self.assertTrue(plist_path.is_file())
            plist_text = plist_path.read_text(encoding="utf-8")
            self.assertIn("dev.delta.agent-bridge.daemon", plist_text)
            self.assertIn("<string>serve</string>", plist_text)
            self.assertGreaterEqual(run_mock.call_count, 2)
            _uninstall_daemon_service(self.home)
            self.assertFalse(plist_path.exists())

        with patch("delta_bridge.installer.platform.system", return_value="Linux"), patch(
            "delta_bridge.installer.shutil.which", return_value="/usr/bin/systemctl"
        ), patch("delta_bridge.installer.subprocess.run") as run_mock:
            unit_str = _install_daemon_service(repo_root, self.home)
            self.assertIsNotNone(unit_str)
            unit_path = Path(str(unit_str))
            self.assertTrue(unit_path.is_file())
            unit_text = unit_path.read_text(encoding="utf-8")
            self.assertIn("ExecStart=", unit_text)
            self.assertIn("serve", unit_text)
            self.assertGreaterEqual(run_mock.call_count, 2)
            _uninstall_daemon_service(self.home)
            self.assertFalse(unit_path.exists())


if __name__ == "__main__":
    unittest.main()
