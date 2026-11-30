"""Business outcomes across branch, conflict, and publication state."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

import cow_merge
from cow_merge.audit import audit
from cow_merge.branch import branch_snapshot, register
from cow_merge.conflict import arbitrate, recompute
from cow_merge.publish import inspect, publish, rollback
from cow_merge.store import connect, digest, row


def branch(name: str, writes: list[dict], *, volume: str = "v",
           base: str = "base", blocks: dict | None = None) -> dict:
    return {"volume": volume, "branch": name, "base_version": base,
            "base_blocks": blocks if blocks is not None else {"0": "root", "1": "old"},
            "writes": writes}


def write(seq: int, block: int, value: str, prefix: str = "e") -> dict:
    return {"seq": seq, "event_id": f"{prefix}-{seq}", "block": block, "value": value}


class MergeWorkflowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db = connect(Path(self.tmp.name) / "state.sqlite")

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def pair(self, left=None, right=None, *, blocks=None):
        left = left if left is not None else [write(1, 1, "L", "l")]
        right = right if right is not None else [write(1, 2, "R", "r")]
        base = blocks if blocks is not None else {"0": "root", "1": "old"}
        self.assertEqual(register(self.db, branch("L", left, blocks=base))["decision"], "accepted")
        self.assertEqual(register(self.db, branch("R", right, blocks=base))["decision"], "accepted")
        return {"merge_id": "m", "volume": "v", "left_branch": "L",
                "right_branch": "R", "mode": "auto"}

    def test_module_is_imported_from_current_checkout(self):
        self.assertIn("solo11-0408", str(Path(cow_merge.__file__).resolve()))
        print("imported_module_file=", Path(cow_merge.__file__).resolve())

    def test_branch_persists_and_rewrites_in_sequence(self):
        request = branch("L", [write(1, 1, "first"), write(2, 1, "last")])
        self.assertEqual(register(self.db, request)["decision"], "accepted")
        snapshot = branch_snapshot(self.db, "v", "L")
        self.assertEqual(snapshot["blocks"]["1"], "last")
        self.assertEqual(snapshot["head"]["seq"], 2)
        self.assertEqual(self.db.execute("SELECT count(*) FROM branch_events").fetchone()[0], 2)

    def test_branch_gap_is_rejected_without_partial_write(self):
        result = register(self.db, branch("L", [write(2, 1, "late")]))
        self.assertEqual(result["decision"], "rejected")
        self.assertEqual(self.db.execute("SELECT count(*) FROM branch_events").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM evidence").fetchone()[0], 1)

    def test_branch_replay_is_idempotent_and_event_reuse_is_rejected(self):
        request = branch("L", [write(1, 1, "first")])
        first = register(self.db, request)
        second = register(self.db, request)
        self.assertEqual(first["head_digest"], second["head_digest"])
        self.assertEqual(self.db.execute("SELECT count(*) FROM branch_events").fetchone()[0], 1)
        bad = branch("L", [write(1, 1, "different")])
        self.assertEqual(register(self.db, bad)["decision"], "rejected")
        self.assertEqual(branch_snapshot(self.db, "v", "L")["blocks"]["1"], "first")

    def test_branch_base_content_cannot_change_silently(self):
        register(self.db, branch("L", [write(1, 1, "first")]))
        altered = branch("R", [write(1, 2, "second")], blocks={"0": "forged"})
        self.assertEqual(register(self.db, altered)["decision"], "rejected")
        self.assertIsNone(row(self.db, "SELECT * FROM branch_heads WHERE branch='R'"))

    def test_unknown_base_without_content_evidence_is_rejected(self):
        request = branch("L", [write(1, 1, "value")])
        request.pop("base_blocks")
        self.assertEqual(register(self.db, request)["decision"], "rejected")
        self.assertIsNone(row(self.db, "SELECT * FROM base_versions WHERE volume='v'"))

    def test_duplicate_event_id_inside_batch_is_rejected_atomically(self):
        request = branch("L", [write(1, 1, "first"), {
            "seq": 2, "event_id": "e-1", "block": 2, "value": "second"}])
        self.assertEqual(register(self.db, request)["decision"], "rejected")
        self.assertEqual(self.db.execute("SELECT count(*) FROM branch_events").fetchone()[0], 0)

    def test_sparse_hole_inherits_base_after_write(self):
        request = branch("L", [write(1, 1, "temp"), {
            "seq": 2, "event_id": "hole", "block": 1, "op": "inherit"}])
        register(self.db, request)
        self.assertEqual(branch_snapshot(self.db, "v", "L")["blocks"]["1"], "old")

    def test_disjoint_writes_are_merged_with_base_holes(self):
        contract = self.pair()
        result = arbitrate(self.db, contract)
        self.assertEqual(result["decision"], "ready")
        current = recompute(self.db, "m")
        self.assertEqual(current["blocks"], {"0": "root", "1": "L", "2": "R"})
        self.assertEqual(self.db.execute("SELECT count(*) FROM merge_contracts").fetchone()[0], 1)

    def test_different_base_versions_cannot_share_merge_contract(self):
        register(self.db, branch("L", [write(1, 1, "left", "l")], base="v1"))
        register(self.db, branch("R", [write(1, 1, "right", "r")], base="v2"))
        result = arbitrate(self.db, {"merge_id": "m", "volume": "v",
                                     "left_branch": "L", "right_branch": "R"})
        self.assertEqual(result["decision"], "blocked")
        self.assertIn("different base", result["reason"])

    def test_merge_id_cannot_be_rebound_to_another_branch_pair(self):
        contract = self.pair()
        self.assertEqual(arbitrate(self.db, contract)["decision"], "ready")
        register(self.db, branch("third", [write(1, 4, "third", "t")]))
        changed = {**contract, "right_branch": "third"}
        self.assertEqual(arbitrate(self.db, changed)["decision"], "rejected")
        saved = row(self.db, "SELECT * FROM merge_contracts WHERE merge_id='m'")
        self.assertEqual(saved["right_branch"], "R")

    def test_identical_overlapping_write_is_not_a_conflict(self):
        contract = self.pair(left=[write(1, 1, "same", "l")],
                             right=[write(1, 1, "same", "r")])
        self.assertEqual(arbitrate(self.db, contract)["decision"], "ready")
        self.assertEqual(recompute(self.db, "m")["blocks"]["1"], "same")

    def test_different_overlapping_writes_block_auto_merge(self):
        contract = self.pair(left=[write(1, 1, "left", "l")],
                             right=[write(1, 1, "right", "r")])
        result = arbitrate(self.db, contract)
        self.assertEqual(result["decision"], "blocked")
        self.assertEqual(result["cases"][0]["state"], "unresolved")
        self.assertIsNone(row(self.db, "SELECT * FROM merge_transactions WHERE merge_id='m'"))

    def test_manual_resolution_must_bind_exact_conflict_evidence(self):
        contract = self.pair(left=[write(1, 1, "left", "l")],
                             right=[write(1, 1, "right", "r")])
        blocked = arbitrate(self.db, contract)
        proof = blocked["cases"][0]["evidence_digest"]
        manual = {**contract, "mode": "manual",
                  "resolutions": {"1": {"choice": "right", "evidence_digest": "forged"}}}
        self.assertEqual(arbitrate(self.db, manual)["decision"], "blocked")
        manual["resolutions"]["1"]["evidence_digest"] = proof
        self.assertEqual(arbitrate(self.db, manual)["decision"], "ready")
        self.assertEqual(recompute(self.db, "m")["blocks"]["1"], "right")
        case = row(self.db, "SELECT * FROM conflict_cases WHERE merge_id='m' AND block=1")
        self.assertEqual(case["state"], "resolved")

    def test_remove_and_concurrent_write_need_resolution(self):
        left = [{"seq": 1, "event_id": "remove", "block": 1, "op": "remove"}]
        contract = self.pair(left=left, right=[write(1, 1, "new", "r")])
        self.assertEqual(arbitrate(self.db, contract)["decision"], "blocked")

    def test_publish_is_mountable_and_idempotent(self):
        self.pair()
        arbitrate(self.db, {"merge_id": "m", "volume": "v", "left_branch": "L",
                            "right_branch": "R", "mode": "auto"})
        first = publish(self.db, {"merge_id": "m", "candidate_version": "merged"})
        second = publish(self.db, {"merge_id": "m", "candidate_version": "merged"})
        self.assertEqual(first["decision"], "published")
        self.assertEqual(second["decision"], "published")
        self.assertEqual(inspect(self.db, "v", "merged")["decision"], "mountable")
        self.assertEqual(inspect(self.db, "v", "merged")["blocks"]["2"], "R")
        self.assertEqual(self.db.execute("SELECT count(*) FROM published_versions").fetchone()[0], 1)

    def test_prepared_candidate_survives_restart_and_resumes(self):
        self.pair()
        arbitrate(self.db, {"merge_id": "m", "volume": "v", "left_branch": "L",
                            "right_branch": "R", "mode": "auto"})
        request = {"merge_id": "m", "candidate_version": "merged"}
        self.assertEqual(publish(self.db, {**request, "pause_before_commit": True})["decision"],
                         "prepared")
        self.assertEqual(inspect(self.db, "v", "merged")["decision"], "unavailable")
        self.db.close()
        self.db = connect(Path(self.tmp.name) / "state.sqlite")
        self.assertEqual(publish(self.db, request)["decision"], "published")
        self.assertEqual(inspect(self.db, "v", "merged")["decision"], "mountable")

    def test_source_advance_after_prepare_blocks_commit(self):
        self.pair()
        arbitrate(self.db, {"merge_id": "m", "volume": "v", "left_branch": "L",
                            "right_branch": "R", "mode": "auto"})
        request = {"merge_id": "m", "candidate_version": "merged"}
        publish(self.db, {**request, "pause_before_commit": True})
        self.assertEqual(register(self.db, branch("L", [write(2, 3, "late", "l")]))["decision"],
                         "accepted")
        self.assertEqual(publish(self.db, request)["decision"], "stale")
        self.assertEqual(inspect(self.db, "v", "merged")["decision"], "unavailable")
        self.assertEqual(audit(self.db, "m")["decision"], "untrusted")

    def test_arbitration_rejects_stale_source_without_overwriting_contract(self):
        contract = self.pair()
        self.assertEqual(arbitrate(self.db, contract)["decision"], "ready")
        before = row(self.db, "SELECT * FROM merge_contracts WHERE merge_id='m'")
        register(self.db, branch("R", [write(2, 3, "next", "r")]))
        self.assertEqual(arbitrate(self.db, contract)["decision"], "stale")
        after = row(self.db, "SELECT * FROM merge_contracts WHERE merge_id='m'")
        self.assertEqual(before["result_digest"], after["result_digest"])

    def test_audit_detects_changed_published_payload(self):
        contract = self.pair()
        arbitrate(self.db, contract)
        publish(self.db, {"merge_id": "m", "candidate_version": "merged"})
        self.assertEqual(audit(self.db, "m")["decision"], "verified")
        self.db.execute("UPDATE published_versions SET blocks_json='{}' WHERE merge_id='m'")
        self.db.commit()
        result = audit(self.db, "m")
        self.assertEqual(result["decision"], "untrusted")
        self.assertFalse(result["checks"]["published_checksum"])

    def test_rolled_back_version_cannot_be_republished(self):
        contract = self.pair()
        arbitrate(self.db, contract)
        request = {"merge_id": "m", "candidate_version": "merged"}
        publish(self.db, request)
        rollback(self.db, {"merge_id": "m"})
        self.assertEqual(publish(self.db, request)["decision"], "rejected")
        self.assertEqual(inspect(self.db, "v", "merged")["decision"], "unavailable")
        new_branch = branch("after-rollback", [write(1, 5, "new", "n")],
                            base="merged")
        new_branch.pop("base_blocks")
        self.assertEqual(register(self.db, new_branch)["decision"], "rejected")

    def test_candidate_version_name_is_exclusive_across_merges(self):
        contract = self.pair()
        arbitrate(self.db, contract)
        self.assertEqual(publish(self.db, {"merge_id": "m",
                                           "candidate_version": "merged"})["decision"],
                         "published")
        other = {**contract, "merge_id": "m2"}
        self.assertEqual(arbitrate(self.db, other)["decision"], "ready")
        result = publish(self.db, {"merge_id": "m2", "candidate_version": "merged"})
        self.assertEqual(result["decision"], "rejected")

    def test_published_version_can_be_next_branch_base(self):
        self.pair()
        arbitrate(self.db, {"merge_id": "m", "volume": "v", "left_branch": "L",
                            "right_branch": "R", "mode": "auto"})
        publish(self.db, {"merge_id": "m", "candidate_version": "merged"})
        next_branch = branch("next", [write(1, 4, "next", "n")], base="merged")
        next_branch.pop("base_blocks")
        self.assertEqual(register(self.db, next_branch)["decision"], "accepted")
        self.assertEqual(branch_snapshot(self.db, "v", "next")["blocks"]["2"], "R")

    def test_rollback_unmounts_candidate_but_retains_old_base(self):
        self.pair()
        arbitrate(self.db, {"merge_id": "m", "volume": "v", "left_branch": "L",
                            "right_branch": "R", "mode": "auto"})
        publish(self.db, {"merge_id": "m", "candidate_version": "merged"})
        self.assertEqual(rollback(self.db, {"merge_id": "m"})["decision"], "rolled_back")
        self.assertEqual(inspect(self.db, "v", "merged")["decision"], "unavailable")
        self.assertEqual(inspect(self.db, "v", "base")["decision"], "mountable")

    def test_evidence_input_digest_matches_original_request(self):
        request = branch("L", [write(1, 1, "x")])
        result = register(self.db, request)
        evidence = row(self.db, "SELECT * FROM evidence WHERE id=?", (result["evidence_id"],))
        self.assertEqual(evidence["input_digest"], digest(request))
        self.assertEqual(json.loads(evidence["detail_json"])["events_added"], 1)


if __name__ == "__main__":
    unittest.main()
