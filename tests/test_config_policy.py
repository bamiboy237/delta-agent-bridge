"""Tests for delta_bridge.config and per-repo `.delta/settings.json`."""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from delta_bridge.config import (
    data_dir,
    load_global_config,
    load_repo_policy,
    resolve_organization,
    resolve_sync_mode,
    save_global_config,
    save_repo_policy,
)
from tests.fakes import install_fake_delta


class TestConfigPolicy(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.tmp_path = Path(self.tmp.name)
        self.orig_env = dict(os.environ)
        os.environ["DELTA_BRIDGE_DATA"] = str(self.tmp_path / "data")

    def tearDown(self) -> None:
        os.environ.clear()
        os.environ.update(self.orig_env)
        self.tmp.cleanup()

    def test_data_dir_ignores_plugin_data_to_prevent_split_brain(self) -> None:
        from unittest.mock import patch

        os.environ.pop("DELTA_BRIDGE_DATA", None)
        os.environ["PLUGIN_DATA"] = str(self.tmp_path / "plugin_data_isolated")
        fake_default = str(self.tmp_path / "home" / ".local" / "state" / "delta-agent-bridge")
        with patch("delta_bridge.config.os.path.expanduser", side_effect=lambda p: fake_default if p == "~/.local/state/delta-agent-bridge" else p):
            resolved = data_dir()
        self.assertEqual(resolved, Path(fake_default))

    def test_global_defaults_include_60k_budget_and_compact(self) -> None:
        cfg = load_global_config()
        self.assertEqual(cfg["inbound_budget_chars"], 60_000)
        self.assertEqual(cfg["record_detail"], "compact")
        self.assertEqual(cfg["default_sync_mode"], "manual")
        save_global_config({"inbound_budget_chars": 45_000})
        self.assertEqual(load_global_config()["inbound_budget_chars"], 45_000)

    def test_repo_policy_adds_git_info_exclude_idempotently(self) -> None:
        repo = self.tmp_path / "repo"
        repo.mkdir()
        subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
        save_repo_policy(str(repo), sync_mode="team", organization_id="org_abc")
        save_repo_policy(str(repo), sync_mode="private", organization_id="org_abc")
        policy = load_repo_policy(str(repo))
        self.assertEqual(policy["sync_mode"], "private")
        self.assertEqual(policy["organization_id"], "org_abc")

        exclude_text = (repo / ".git" / "info" / "exclude").read_text(encoding="utf-8")
        self.assertEqual(exclude_text.count(".delta/settings.json"), 1)
        self.assertEqual(resolve_sync_mode(str(repo), load_global_config()), "private")

    def test_resolve_organization_fallback_to_current_org(self) -> None:
        delta_bin, state_path = install_fake_delta(self.tmp_path)
        os.environ["DELTA_BIN"] = str(delta_bin)
        os.environ["FAKE_DELTA_STATE"] = str(state_path)
        self.assertEqual(resolve_organization(None, load_global_config()), "org_1")


if __name__ == "__main__":
    unittest.main()
