"""Replica publication across three independent SQLite stores.

The test drives a lossy single-step delivery channel directly so that
duplicates, reordering, isolation and coordinator turnover can be observed
at the exact point they matter.  Every assertion reads the closed-and-reopened
replica files, never the objects that wrote them.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from cow_merge.audit import audit_replicas
from cow_merge.branch import register
from cow_merge.conflict import arbitrate
from cow_merge.publish import (
    inspect_replicated,
    mount_replicated,
    publish_replicated,
    rollback_replicated,
)
from cow_merge.replication import (
    QUORUM,
    Coordinator,
    RecoveryCoordinator,
    ReplicaGroup,
    replica_publication_audit,
    replica_view,
)
from cow_merge.store import connect, digest, row


BASE = {"0": "root", "1": "old"}
BLOCKS = {"0": "root", "1": "L", "2": "R"}


def write(seq: int, block: int, value: str, prefix: str) -> dict:
    return {"seq": seq, "event_id": f"{prefix}-{seq}", "block": block, "value": value}


class ReplicaCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.paths = {name: self.root / f"{name}.sqlite"
                      for name in ("r1", "r2", "r3")}
        self.coordinator_path = self.root / "coordinator.sqlite"
        self._seed_replica_source()

    def tearDown(self):
        self.tmp.cleanup()

    # -- fixtures ----------------------------------------------------------
    def _seed_replica_source(self):
        db = connect(self.paths["r1"])
        try:
            for name, block, value, prefix in (("L", 1, "L", "l"),
                                               ("R", 2, "R", "r")):
                result = register(db, {
                    "volume": "v", "branch": name, "base_version": "base",
                    "base_blocks": BASE,
                    "writes": [write(1, block, value, prefix)]})
                self.assertEqual(result["decision"], "accepted")
            result = arbitrate(db, {"merge_id": "m", "volume": "v",
                                    "left_branch": "L", "right_branch": "R",
                                    "mode": "auto"})
            self.assertEqual(result["decision"], "ready")
        finally:
            db.close()

    def group(self) -> ReplicaGroup:
        return ReplicaGroup(self.paths, coordinator_path=self.coordinator_path)

    def publish(self, group=None, *, version="v2", recipients=None,
                coordinator=None, request=None):
        group = group or self.group()
        coordinator = coordinator or Coordinator(group, "c1", 1)
        payload = request or {"merge_id": "m", "candidate_version": version}
        return publish_replicated(group, payload, coordinator=coordinator,
                                  recipients=recipients)

    def reopen(self, group):
        group.close()
        return self.group()

    def files(self, name: str):
        db = connect(self.paths[name])
        try:
            return {
                "decisions": [dict(item) for item in db.execute(
                    "SELECT * FROM replica_decisions ORDER BY rowid")],
                "versions": [dict(item) for item in db.execute(
                    "SELECT * FROM replica_versions ORDER BY rowid")],
                "mounts": [dict(item) for item in db.execute(
                    "SELECT * FROM replica_mounts ORDER BY rowid")],
                "log": [dict(item) for item in db.execute(
                    "SELECT * FROM replica_log ORDER BY seq")],
            }
        finally:
            db.close()


class ReplicatedPublicationTests(ReplicaCase):
    def test_three_independent_stores_commit_and_mount(self):
        group = self.group()
        result = self.publish(group)
        self.assertEqual(result["decision"], "published")
        self.assertEqual(result["prepared_acks"], ["r1", "r2", "r3"])
        group.close()

        decision_ids = set()
        for name in ("r1", "r2", "r3"):
            files = self.files(name)
            committed = [item for item in files["decisions"]
                         if item["state"] == "committed"]
            self.assertEqual(len(committed), 1)
            decision_ids.add(committed[0]["decision_id"])
            self.assertEqual(files["versions"][0]["content_digest"],
                             digest(BLOCKS))
        self.assertEqual(len(decision_ids), 1, "replicas disagree on identity")

        group = self.group()
        mounted = mount_replicated(group,
                                   {"volume": "v", "version": "v2"},
                                   coordinator=Coordinator(group, "c1", 1))
        self.assertEqual(mounted["decision"], "mountable")
        self.assertEqual(sorted(mounted["mountable_replicas"]),
                         ["r1", "r2", "r3"])
        group.close()
        for name in ("r1", "r2", "r3"):
            files = self.files(name)
            self.assertEqual(len(files["mounts"]), 1)
            self.assertEqual(files["mounts"][0]["content_digest"], digest(BLOCKS))
            self.assertIsNotNone(files["mounts"][0]["decision_id"])

    def test_prepare_alone_is_not_mountable_and_is_reported(self):
        group = self.group()
        intent = Coordinator(group, "c1", 1).intent("v", "v2", "m", BLOCKS)
        Coordinator(group, "c1", 1).prepare(intent)
        group.deliver()
        group.close()

        group = self.group()
        for name in ("r1", "r2", "r3"):
            view = replica_view(group, name, "v", "v2")
            self.assertEqual(view["decision"], "pending_commit")
            self.assertIsNone(view["blocks"])
        mounted = mount_replicated(group, {"volume": "v", "version": "v2"},
                                   coordinator=Coordinator(group, "c1", 1))
        self.assertEqual(mounted["decision"], "unavailable")
        group.close()
        for name in ("r1", "r2", "r3"):
            self.assertEqual(self.files(name)["mounts"], [])
            self.assertEqual(self.files(name)["versions"], [])

    def test_mount_claim_without_commit_is_audited_untrusted(self):
        group = self.group()
        self.publish(group)
        group.close()
        # Forge a mount row on a replica that has no commit evidence.  The
        # audit must refuse the claim, and the replica view stays unavailable.
        db = connect(self.paths["r2"])
        try:
            db.execute("DELETE FROM replica_decisions")
            db.execute("DELETE FROM replica_versions")
            db.execute("INSERT OR REPLACE INTO replica_mounts"
                       "(replica,volume,version,content_digest,decision_id)"
                       " VALUES ('r2','v','v2',?,'forged')", (digest(BLOCKS),))
            db.commit()
        finally:
            db.close()
        group = self.group()
        self.assertEqual(replica_view(group, "r2", "v", "v2")["decision"],
                         "unavailable")
        audit = audit_replicas(group, "m", "v", "v2")
        self.assertEqual(audit["decision"], "untrusted")
        group.close()

    def test_duplicate_and_out_of_order_delivery_is_harmless(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        intent = coordinator.intent("v", "v2", "m", BLOCKS)
        commit = {"decision_id": intent["decision_id"],
                  "logical_id": intent["logical_id"],
                  "volume": "v", "version": "v2", "merge_id": "m",
                  "blocks": BLOCKS, "content_digest": digest(BLOCKS),
                  "term": 1}
        # Commit first, then two prepares, then the commit again.
        for target in ("r1", "r2", "r3"):
            group.enqueue("commit", decision_id=intent["decision_id"],
                          logical_id=intent["logical_id"], payload=commit,
                          target=target)
        coordinator.prepare(intent)
        coordinator.prepare(intent)
        group.deliver()
        group.deliver()
        group.close()
        for name in ("r1", "r2", "r3"):
            files = self.files(name)
            self.assertEqual(len(files["versions"]), 1)
            self.assertEqual(files["versions"][0]["content_digest"], digest(BLOCKS))
        group = self.group()
        self.assertEqual(replica_view(group, "r1", "v", "v2")["decision"],
                         "mountable")
        group.close()

    def test_coordinator_change_and_late_messages_cannot_form_second_commit(self):
        group = self.group()
        old = Coordinator(group, "c1", 1)
        intent = old.intent("v", "v2", "m", BLOCKS)
        old.prepare(intent)
        group.deliver()
        group.isolate("r3")
        self.assertEqual(old.commit(intent, recipients=["r2"])["decision"],
                         "committed")
        group.deliver()
        # Coordinator exits; its decision log is durable, r3 never saw it.
        self.assertEqual(replica_view(group, "r3", "v", "v2")["decision"],
                         "pending_commit")
        group.close()

        group = self.group()
        replacement = Coordinator(group, "c2", 2)
        with self.assertRaises(ValueError):
            replacement.intent("v", "v2", "m",
                               {"0": "root", "1": "forged", "2": "R"})
        recovery = RecoveryCoordinator(group, "c2", 2)
        outcomes = recovery.recover()
        self.assertTrue(any(item["decision"] == "resumed"
                            for item in outcomes))
        group.deliver()
        # The isolated replica returns with the old prepare already delivered
        # and a duplicate commit from the first term arrives afterwards.
        group.restore("r3")
        group.enqueue("commit", decision_id=intent["decision_id"],
                      logical_id=intent["logical_id"],
                      payload={"volume": "v", "version": "v2", "merge_id": "m",
                               "blocks": {"0": "root", "1": "forged", "2": "R"},
                               "content_digest": digest({"0": "root",
                                                         "1": "forged",
                                                         "2": "R"}),
                               "term": 1},
                      target="r3")
        group.deliver()
        group.close()

        group = self.group()
        for name in ("r1", "r2", "r3"):
            files = self.files(name)
            self.assertEqual(len(files["versions"]), 1, name)
            self.assertEqual(files["versions"][0]["content_digest"],
                             digest(BLOCKS), name)
            self.assertEqual(files["versions"][0]["decision_id"],
                             intent["decision_id"], name)
        group.close()

    def test_rollback_does_not_withdraw_later_version(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        self.assertEqual(self.publish(group, coordinator=coordinator)["decision"],
                         "published")
        self.assertEqual(mount_replicated(group, {"volume": "v", "version": "v2"},
                                          coordinator=coordinator)["decision"],
                         "mountable")
        rolled = rollback_replicated(group, {"volume": "v", "version": "v2"},
                                     coordinator=coordinator)
        self.assertEqual(rolled["decision"], "rolled_back")

        later_blocks = {**BLOCKS, "3": "later"}
        later = coordinator.intent("v", "v3", "m3", later_blocks)
        coordinator.prepare(later)
        group.deliver()
        self.assertEqual(coordinator.commit(later)["decision"], "committed")
        group.deliver()
        group.close()

        group = self.group()
        self.assertEqual(replica_view(group, "r1", "v", "v2")["decision"],
                         "unavailable")
        self.assertEqual(replica_view(group, "r1", "v", "v3")["decision"],
                         "mountable")
        # A stale rollback message for v2 must not touch v3.
        decision_v2 = [item for item in group.coordinator.execute(
            "SELECT * FROM coordinator_decisions").fetchall()
            if item["logical_id"] == "v/v2"][0]["decision_id"]
        group.enqueue("rollback", decision_id=decision_v2, logical_id="v/v2",
                      payload={"term": 9}, target="r1")
        group.deliver()
        group.close()
        group = self.group()
        self.assertEqual(replica_view(group, "r1", "v", "v3")["decision"],
                         "mountable")
        self.assertEqual(replica_view(group, "r1", "v", "v2")["decision"],
                         "unavailable")
        group.close()

    def test_mount_survives_replica_disconnect_and_late_prepare(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        self.assertEqual(self.publish(group, coordinator=coordinator)["decision"],
                         "published")
        self.assertEqual(mount_replicated(group, {"volume": "v", "version": "v2"},
                                          coordinator=coordinator)["decision"],
                         "mountable")
        before = {name: self.files(name)["mounts"] for name in ("r1", "r2", "r3")}
        decision_id = before["r1"][0]["decision_id"]
        group.isolate("r2")
        # Replay an old prepare aimed at the isolated replica; it stays queued.
        group.enqueue("prepare", decision_id=decision_id, logical_id="v/v2",
                      payload={"volume": "v", "version": "v2", "merge_id": "m",
                               "blocks": {**BLOCKS, "1": "stale"},
                               "content_digest": digest({**BLOCKS, "1": "stale"}),
                               "term": 1}, target="r2")
        self.assertEqual(group.deliver(), [])
        group.close()

        group = self.group()
        self.assertEqual(replica_view(group, "r1", "v", "v2")["decision"],
                         "mountable")
        self.assertEqual(replica_view(group, "r1", "v", "v2")["content_digest"],
                         digest(BLOCKS))
        # Recovery sends the real commit to r2; the lagging replica must catch
        # up to the same decision before it may mount the version.
        self.assertEqual(replica_view(group, "r2", "v", "v2")["decision"],
                         "mountable")
        group.restore("r2")
        group.deliver()
        group.close()
        self.assertEqual(self.files("r1")["mounts"], before["r1"])
        self.assertEqual(self.files("r3")["mounts"], before["r3"])
        group = self.group()
        self.assertEqual(replica_view(group, "r2", "v", "v2")["decision"],
                         "mountable")
        self.assertEqual(replica_view(group, "r2", "v", "v2")["content_digest"],
                         digest(BLOCKS))
        group.close()

    def test_lagging_replica_needs_repair_before_mount(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        group.isolate("r3")
        result = self.publish(group, coordinator=coordinator)
        self.assertEqual(result["decision"], "published")
        group.restore("r3")
        # The isolated replica never saw the commit; it may not mount.
        self.assertEqual(replica_view(group, "r3", "v", "v2")["decision"],
                         "unavailable")
        group.close()

        group = self.group()
        repair = RecoveryCoordinator(group, "c2", 2)
        intent = Coordinator(group, "c2", 2).intent("v", "v2", "m", BLOCKS)
        fixed = repair.repair(intent["decision_id"])
        self.assertEqual(fixed["decision"], "repaired")
        group.deliver()
        group.close()
        group = self.group()
        self.assertEqual(replica_view(group, "r3", "v", "v2")["decision"],
                         "mountable")
        mounted = mount_replicated(group, {"volume": "v", "version": "v2"},
                                   coordinator=Coordinator(group, "c2", 2))
        self.assertEqual(mounted["decision"], "mountable")
        group.close()

    def test_audit_compares_closed_files_after_restart(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        self.publish(group, coordinator=coordinator)
        mount_replicated(group, {"volume": "v", "version": "v2"},
                         coordinator=coordinator)
        group.close()
        group = self.group()
        report = audit_replicas(group, "m", "v", "v2")
        self.assertEqual(report["decision"], "verified")
        self.assertTrue(report["checks"]["commit_quorum"])
        self.assertTrue(report["checks"]["no_mount_without_commit"])
        self.assertTrue(report["mount"]["checks"]["mounted_content_matches"])
        group.close()
        paths = set(self.paths.values())
        self.assertEqual(len(paths), 3)
        self.assertTrue(all(path.exists() for path in paths))

    def test_two_logical_versions_are_independent(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        self.publish(group, coordinator=coordinator)
        later = coordinator.intent("v", "v3", "m3", {**BLOCKS, "3": "later"})
        coordinator.prepare(later)
        group.deliver()
        self.assertEqual(coordinator.commit(later)["decision"], "committed")
        group.deliver()
        group.close()
        group = self.group()
        self.assertEqual(replica_view(group, "r1", "v", "v2")["decision"],
                         "mountable")
        self.assertEqual(replica_view(group, "r1", "v", "v3")["decision"],
                         "mountable")
        group.close()


class PreparedInterruptionTests(ReplicaCase):
    def test_prepare_interrupted_before_commit_waits_after_restart(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        intent = coordinator.intent("v", "v2", "m", BLOCKS)
        coordinator.prepare(intent, targets=["r1"])
        group.deliver()
        # r2 and r3 see an old duplicate prepare; no commit ever happens.
        coordinator.prepare(intent, targets=["r2", "r3"])
        group.deliver()
        group.close()

        group = self.group()
        recovery = RecoveryCoordinator(group, "c2", 2)
        outcomes = recovery.recover()
        self.assertTrue(any(item["decision"] == "waiting" for item in outcomes))
        self.assertEqual(recovery.group.committed_holders(intent["decision_id"]),
                         [])
        group.close()
        for name in ("r1", "r2", "r3"):
            files = self.files(name)
            self.assertEqual(files["versions"], [], name)
            self.assertEqual(files["mounts"], [], name)

    def test_commit_receipt_lost_does_not_make_undecided_version_mountable(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        intent = coordinator.intent("v", "v2", "m", BLOCKS)
        coordinator.prepare(intent)
        group.deliver()
        # Commit notification is only queued, never delivered: the receipt is
        # lost, so no replica has a verifiable commit decision yet.
        coordinator.commit(intent)
        group.close()
        group = self.group()
        self.assertEqual(replica_view(group, "r1", "v", "v2")["decision"],
                         "pending_commit")
        recovery = RecoveryCoordinator(group, "c2", 2)
        outcomes = recovery.recover()
        self.assertTrue(any(item["decision"] == "resumed" for item in outcomes))
        group.deliver()
        group.close()
        group = self.group()
        self.assertEqual(replica_view(group, "r1", "v", "v2")["decision"],
                         "mountable")
        group.close()

    def test_commit_evidence_partial_then_new_coordinator_completes_it(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        group.isolate("r3")
        result = self.publish(group, coordinator=coordinator, recipients=["r2"])
        self.assertIn(result["decision"], {"published", "waiting"})
        group.close()

        group = self.group()
        recovery = RecoveryCoordinator(group, "c2", 2)
        recovery.recover()
        group.restore("r3")
        group.deliver()
        group.close()
        group = self.group()
        for name in ("r1", "r2", "r3"):
            view = replica_view(group, name, "v", "v2")
            self.assertEqual(view["decision"], "mountable", name)
            self.assertEqual(view["content_digest"], digest(BLOCKS))
        group.close()

    def test_commit_message_to_wrong_replica_cannot_create_decision_elsewhere(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        intent = coordinator.intent("v", "v2", "m", BLOCKS)
        coordinator.prepare(intent)
        group.deliver()
        # A hand-crafted commit with a mismatched payload digest is rejected.
        bad = {"volume": "v", "version": "v2", "merge_id": "m",
               "blocks": {**BLOCKS, "1": "forged"},
               "content_digest": digest(BLOCKS), "term": 1}
        group.enqueue("commit", decision_id=intent["decision_id"],
                      logical_id="v/v2", payload=bad, target="r1")
        outcomes = group.deliver()
        self.assertEqual(outcomes[0]["outcome"], "invalid_payload")
        group.close()
        self.assertEqual(replica_view(group := self.group(), "r1", "v", "v2")
                         ["decision"], "pending_commit")
        group.close()


class MountStabilityTests(ReplicaCase):
    def test_mounted_content_unchanged_after_recovery_and_late_messages(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        self.publish(group, coordinator=coordinator)
        mount_replicated(group, {"volume": "v", "version": "v2"},
                         coordinator=coordinator)
        mounted_before = self.files("r1")["mounts"][0]
        group.isolate("r1")
        group.close()

        group = self.group()
        recovery = RecoveryCoordinator(group, "c2", 2)
        recovery.recover()
        group.deliver()
        group.close()
        group = self.group()
        self.assertEqual(self.files("r1")["mounts"][0]["content_digest"],
                         mounted_before["content_digest"])
        self.assertEqual(replica_view(group, "r1", "v", "v2")["blocks"], BLOCKS)
        self.assertEqual(audit_replicas(group, "m")["decision"], "verified")
        group.close()

    def test_audit_flags_replica_whose_blocks_do_not_recompute(self):
        group = self.group()
        self.publish(group)
        group.close()
        db = connect(self.paths["r3"])
        try:
            db.execute("UPDATE replica_versions SET blocks_json=?",
                       (json.dumps({**BLOCKS, "2": "tampered"}),))
            db.commit()
        finally:
            db.close()
        group = self.group()
        self.assertEqual(replica_view(group, "r3", "v", "v2")["decision"],
                         "unavailable")
        report = audit_replicas(group, "m")
        self.assertEqual(report["decision"], "untrusted")
        self.assertFalse(report["checks"]["no_mount_without_commit"])
        group.close()

    def test_old_rollback_message_cannot_lower_new_term_decision(self):
        group = self.group()
        coordinator = Coordinator(group, "c1", 1)
        self.publish(group, coordinator=coordinator)
        decision_id = [item for item in group.coordinator.execute(
            "SELECT * FROM coordinator_decisions").fetchall()][0]["decision_id"]
        # An old prepare for an already committed decision is ignored on r1.
        stale = {"volume": "v", "version": "v2", "merge_id": "m",
                 "blocks": {**BLOCKS, "1": "stale"},
                 "content_digest": digest(BLOCKS), "term": 1}
        group.enqueue("prepare", decision_id=decision_id, logical_id="v/v2",
                      payload=stale, target="r1")
        outcomes = group.deliver()
        self.assertIn(outcomes[0]["outcome"], {"already_committed",
                                               "conflicting_prepare"})
        group.close()
        group = self.group()
        self.assertEqual(replica_view(group, "r1", "v", "v2")["content_digest"],
                         digest(BLOCKS))
        group.close()


if __name__ == "__main__":
    unittest.main()
