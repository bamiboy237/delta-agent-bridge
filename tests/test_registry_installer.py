"""Tests for delta_bridge.registry and delta_bridge.installer."""

from __future__ import annotations

import json
import os
import tempfile
import unittest
from pathlib import Path

from delta_bridge.installer import install_agent, is_agent_installed, uninstall_agent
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
        self.assertTrue(is_agent_installed(spec, home=self.home))
        self.assertIn("[mcp_servers.other]", toml_path.read_text(encoding="utf-8"))
        self.assertIn("[mcp_servers.delta]", toml_path.read_text(encoding="utf-8"))
        self.assertIn("echo hi", hooks_path.read_text(encoding="utf-8"))
        self.assertIn("delta-hook --adapter codex", hooks_path.read_text(encoding="utf-8"))

        uninstall_agent(spec, home=self.home)
        self.assertIn("[mcp_servers.other]", toml_path.read_text(encoding="utf-8"))
        self.assertNotIn("[mcp_servers.delta]", toml_path.read_text(encoding="utf-8"))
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


if __name__ == "__main__":
    unittest.main()
