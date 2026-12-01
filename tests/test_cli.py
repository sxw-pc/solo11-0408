"""Public CLI fixtures run against isolated SQLite files."""

from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class CLITests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = Path(self.tmp.name) / "state.sqlite"

    def tearDown(self):
        self.tmp.cleanup()

    def run_cli(self, action: str, fixture: str) -> dict:
        process = subprocess.run(
            [sys.executable, "-m", "cow_merge", action,
             "--db", str(self.db), "--fixture", str(ROOT / "fixtures" / fixture)],
            cwd=ROOT, capture_output=True, text=True, check=True)
        return json.loads(process.stdout)

    def test_branch_and_conflict_failures_are_business_decisions(self):
        self.assertEqual(self.run_cli("branch", "branch-failure.json")["decision"], "rejected")
        self.assertEqual(self.run_cli("conflict", "conflict-failure.json")["decision"], "blocked")

    def test_branch_view_materializes_inherited_and_written_blocks(self):
        self.assertEqual(self.run_cli("branch", "branch-normal.json")["decision"], "accepted")
        view = self.run_cli("branch-view", "branch-view.json")
        self.assertEqual(view["decision"], "ready")
        self.assertEqual(view["blocks"]["0"], "boot")
        self.assertEqual(view["blocks"]["1"], "left")
        self.assertEqual(view["seq"], 2)

    def test_independent_publish_fixture_then_inspect_and_audit(self):
        published = self.run_cli("publish", "publish-normal.json")
        self.assertEqual(published["decision"], "published")
        self.assertEqual(self.run_cli("inspect", "inspect-v2.json")["decision"], "mountable")
        self.assertEqual(self.run_cli("audit", "audit-publish.json")["decision"], "verified")
        self.assertEqual(self.run_cli("rollback", "rollback-v2.json")["decision"], "rolled_back")
        self.assertEqual(self.run_cli("inspect", "inspect-v2.json")["decision"], "unavailable")

    def test_broken_contract_blocks_publication_and_preserves_evidence(self):
        result = self.run_cli("publish", "publish-failure.json")
        self.assertEqual(result["decision"], "blocked")
        self.assertEqual(result["upstream"]["decision"], "blocked")
        import sqlite3
        db = sqlite3.connect(self.db)
        try:
            self.assertEqual(db.execute("SELECT state FROM merge_contracts").fetchone()[0], "blocked")
            self.assertEqual(db.execute("SELECT count(*) FROM published_versions").fetchone()[0], 0)
        finally:
            db.close()

    def test_replicated_publish_mount_inspect_audit_and_rollback(self):
        published = self.run_cli("publish-replicated", "publish-replicated.json")
        self.assertEqual(published["decision"], "published")
        self.assertEqual(sorted(published["prepared_acks"]), ["r1", "r2", "r3"])
        mounted = self.run_cli("mount-replicated", "mount-replicated.json")
        self.assertEqual(mounted["decision"], "mountable")
        self.assertEqual(sorted(mounted["mountable_replicas"]), ["r1", "r2", "r3"])
        inspected = self.run_cli("inspect-replicated", "inspect-replicated.json")
        self.assertEqual(inspected["replica"], "r2")
        self.assertEqual(inspected["decision"], "mountable")
        self.assertEqual(inspected["blocks"],
                         {"0": "boot", "1": "left", "2": "right"})
        audited = self.run_cli("audit-replicated", "audit-replicated.json")
        self.assertEqual(audited["decision"], "verified")
        self.assertTrue(audited["mount"]["checks"]["mounted_content_matches"])
        self.assertEqual(self.run_cli("rollback-replicated",
                                      "rollback-replicated.json")["decision"],
                         "rolled_back")
        self.assertEqual(self.run_cli("inspect-replicated",
                                      "inspect-replicated.json")["decision"],
                         "unavailable")
        import sqlite3
        for name in ("r1", "r2", "r3"):
            replica = sqlite3.connect(Path(self.tmp.name) / "state-replicas"
                                      / f"{name}.sqlite")
            try:
                self.assertEqual(replica.execute(
                    "SELECT state FROM replica_decisions").fetchone()[0],
                    "rolled_back")
                self.assertEqual(replica.execute(
                    "SELECT state FROM replica_versions").fetchone()[0],
                    "rolled_back")
            finally:
                replica.close()


if __name__ == "__main__":
    unittest.main()
