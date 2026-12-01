"""Bounded working-set merge evaluation against the classic per-event engine.

The classic implementation (``cow_merge.conflict._contract`` /
``cow_merge.branch.branch_snapshot``) is the semantic reference: every
bounded result is compared against it.  Long histories are evaluated through
readers that refuse access beyond a small working-set budget, and the
persistent output, conflicts and source-coverage proof are read back from
SQLite for acceptance.
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from cow_merge.audit import audit
from cow_merge.bounded import (bounded_arbitrate, bounded_publish, bounded_recompute,
                               branch_block_stream, ensure_segment_run)
from cow_merge.branch import base_blocks, branch_snapshot, events, register
from cow_merge.conflict import _contract
from cow_merge.publish import inspect, rollback
from cow_merge.store import canonical, connect, digest, row
from cow_merge.streams import LeaseExpired, WorkingSet, WorkingSetExceeded

BASE_BLOCKS = {"0": "root", "1": "old", "7": "base-7"}


def branch(name: str, writes: list[dict], *, volume: str = "v",
           base: str = "base", blocks: dict | None = None) -> dict:
    return {"volume": volume, "branch": name, "base_version": base,
            "base_blocks": blocks if blocks is not None else dict(BASE_BLOCKS),
            "writes": writes}


def write(seq: int, block: int, value: str, prefix: str = "e") -> dict:
    return {"seq": seq, "event_id": f"{prefix}-{seq}", "block": block, "value": value}


def collect(stream) -> dict:
    """Drain a lease stream, releasing every lease right after use."""
    out = {}
    while True:
        lease = stream.next()
        if lease is None:
            return out
        out[lease.key] = lease.value
        lease.release()


class FuseWorkingSet(WorkingSet):
    """Simulates a crash after a chosen number of acquisitions."""

    def __init__(self, budget=None, blow_kind=None, blow_after=None):
        super().__init__(budget)
        self.blow_kind = blow_kind
        self.remaining = blow_after

    def acquire(self, kind):
        if self.remaining is not None and (self.blow_kind is None or kind == self.blow_kind):
            self.remaining -= 1
            if self.remaining < 0:
                raise WorkingSetExceeded("simulated crash")
        super().acquire(kind)


class BoundedMergeTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.counter = 0
        self.db = self.fresh_db()

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def fresh_db(self):
        self.counter += 1
        self.db_path = Path(self.tmp.name) / f"state-{self.counter}.sqlite"
        return connect(self.db_path)

    def rebuild(self):
        self.db.close()
        self.db = self.fresh_db()

    def pair(self, left, right, *, blocks=None):
        base = blocks if blocks is not None else dict(BASE_BLOCKS)
        self.assertEqual(register(self.db, branch("L", left, blocks=base))["decision"], "accepted")
        self.assertEqual(register(self.db, branch("R", right, blocks=base))["decision"], "accepted")
        return {"merge_id": "m", "volume": "v", "left_branch": "L",
                "right_branch": "R", "mode": "auto"}

    def segments(self, merge_id: str, source_digest: str) -> dict:
        return {str(r[0]): r[1] for r in self.db.execute(
            "SELECT block, value FROM merge_segments WHERE merge_id=? AND source_digest=?",
            (merge_id, source_digest))}

    def coverage(self, merge_id: str, source_digest: str) -> dict | None:
        return row(self.db, "SELECT * FROM merge_runs WHERE merge_id=? AND source_digest=?",
                   (merge_id, source_digest))

    def cases(self, merge_id: str) -> list[dict]:
        return [{"block": r[0], "left": r[1], "right": r[2], "choice": r[3],
                 "evidence_digest": r[4], "state": r[5]} for r in self.db.execute(
            "SELECT block,left_value,right_value,choice,evidence_digest,state"
            " FROM conflict_cases WHERE merge_id=? ORDER BY block", (merge_id,))]

    def assert_matches_classic(self, request: dict, report: dict):
        classic = _contract(self.db, request)
        self.assertEqual(report["decision"], classic["state"])
        self.assertEqual(self.segments("m", classic["source_digest"]), classic["blocks"])
        self.assertEqual(self.cases("m"), classic["cases"])
        run = self.coverage("m", classic["source_digest"])
        self.assertIsNotNone(run)
        self.assertEqual(run["state"], "complete")
        self.assertEqual(run["conflicts"], len(classic["cases"]))
        lhs = branch_snapshot(self.db, "v", request["left_branch"])["blocks"]
        rhs = branch_snapshot(self.db, "v", request["right_branch"])["blocks"]
        base = base_blocks(self.db, "v", classic["base_version"])
        self.assertEqual(run["blocks_scanned"], len(set(base) | set(lhs) | set(rhs)))
        if classic["state"] == "ready":
            self.assertEqual(report["result_digest"], digest(classic["blocks"]))
            self.assertEqual(run["result_digest"], digest(classic["blocks"]))
        return classic

    def test_branch_stream_matches_snapshot_for_sparse_inherit_history(self):
        writes = [write(1, 7, "temp-early"), write(2, 1, "x"), write(3, 7, "temp-late"),
                  {"seq": 4, "event_id": "reset", "block": 7, "op": "inherit"},
                  {"seq": 5, "event_id": "gone", "block": 1, "op": "remove"}]
        self.assertEqual(register(self.db, branch("L", writes))["decision"], "accepted")
        snapshot = branch_snapshot(self.db, "v", "L")
        streamed = collect(branch_block_stream(self.db, "v", "L", WorkingSet(4)))
        self.assertEqual(streamed, snapshot["blocks"])
        # inherit returns to the branch's original base value, not temp-late.
        self.assertEqual(streamed["7"], "base-7")
        self.assertNotIn("1", streamed)

    def test_bounded_merge_matches_classic_on_small_inputs(self):
        scenarios = []
        scenarios.append(("disjoint", [write(1, 1, "L", "l")], [write(1, 2, "R", "r")], {}))
        scenarios.append(("identical", [write(1, 1, "same", "l")], [write(1, 1, "same", "r")], {}))
        scenarios.append(("conflict", [write(1, 1, "left", "l")], [write(1, 1, "right", "r")], {}))
        scenarios.append(("remove_vs_write",
                          [{"seq": 1, "event_id": "rm", "block": 1, "op": "remove"}],
                          [write(1, 1, "new", "r")], {}))
        scenarios.append(("multi_write_then_inherit",
                          [write(1, 7, "temp-a", "l"), write(2, 7, "temp-b", "l"),
                           {"seq": 3, "event_id": "l-reset", "block": 7, "op": "inherit"}],
                          [write(1, 2, "R", "r")], {}))
        scenarios.append(("inherit_without_base_block",
                          [write(1, 9, "temp", "l"),
                           {"seq": 2, "event_id": "l-hole", "block": 9, "op": "inherit"}],
                          [write(1, 9, "kept", "r")], {}))
        for name, left, right, extra in scenarios:
            with self.subTest(scenario=name):
                self.rebuild()
                request = self.pair(left, right)
                report = bounded_arbitrate(self.db, request, WorkingSet(16))
                self.assert_matches_classic(request, report)

    def test_bounded_merge_matches_classic_for_manual_resolution(self):
        request = self.pair([write(1, 1, "left", "l")], [write(1, 1, "right", "r")])
        blocked = bounded_arbitrate(self.db, request, WorkingSet(16))
        self.assertEqual(blocked["decision"], "blocked")
        proof = blocked["cases"][0]["evidence_digest"]
        manual = {**request, "mode": "manual",
                  "resolutions": {"1": {"choice": "right", "evidence_digest": proof}}}
        report = bounded_arbitrate(self.db, manual, WorkingSet(16))
        self.assertEqual(report["decision"], "ready")
        classic = self.assert_matches_classic(manual, report)
        self.assertEqual(classic["blocks"]["1"], "right")
        self.assertEqual(self.cases("m")[0]["state"], "resolved")

    def test_long_history_merge_stays_within_working_set(self):
        base = {str(i): f"base-{i}" for i in range(150)}
        left_writes = []
        for seq in range(1, 3000):
            block = seq % 150
            if seq % 25 == 0:
                left_writes.append({"seq": seq, "event_id": f"l-{seq}",
                                    "block": block, "op": "inherit"})
            elif seq % 10 == 0:
                left_writes.append({"seq": seq, "event_id": f"l-{seq}",
                                    "block": block, "op": "remove"})
            else:
                left_writes.append(write(seq, block, f"L{seq}", "l"))
        left_writes[0] = write(1, 7, "temp-early", "l")  # first shard writes block 7
        left_writes.append({"seq": 3000, "event_id": "l-reset", "block": 7, "op": "inherit"})
        right_writes = [write(seq, 150 + seq % 150, f"R{seq}", "r") for seq in range(1, 2500)]
        right_writes.append({"seq": 2500, "event_id": "r-noop", "block": 3, "op": "inherit"})
        request = self.pair(left_writes, right_writes, blocks=base)

        ws = WorkingSet(16)
        report = bounded_arbitrate(self.db, request, ws)
        self.assertEqual(report["decision"], "ready")
        self.assertLessEqual(ws.peak, 16)
        self.assertEqual(ws.used, 0, "all leases must be released")

        classic = self.assert_matches_classic(request, report)
        # The scan covered every union key; removes drop base blocks from the
        # confirmed output but never from the coverage count.
        self.assertEqual(self.coverage("m", classic["source_digest"])["blocks_scanned"], 300)
        self.assertLess(len(classic["blocks"]), 300)
        # The first shard's temporary block-7 value never leaks: the final
        # shard's inherit resets the block to the base value.
        self.assertEqual(classic["blocks"]["7"], "base-7")
        self.assertEqual(self.segments("m", classic["source_digest"])["7"], "base-7")

        run = self.coverage("m", classic["source_digest"])
        left_run = row(self.db, "SELECT * FROM segment_runs WHERE run_id=?", (run["left_run"],))
        right_run = row(self.db, "SELECT * FROM segment_runs WHERE run_id=?", (run["right_run"],))
        self.assertEqual((left_run["events_done"], left_run["events_total"]), (3000, 3000))
        self.assertEqual((right_run["events_done"], right_run["events_total"]), (2500, 2500))

        for name, count in (("L", 3000), ("R", 2500)):
            snapshot = branch_snapshot(self.db, "v", name)
            streamed = collect(branch_block_stream(self.db, "v", name, WorkingSet(8)))
            self.assertEqual(streamed, snapshot["blocks"])
            self.assertEqual(len(snapshot["events"]), count)

    def test_reader_rejects_over_budget_access(self):
        self.pair([write(1, 1, "L", "l")], [write(1, 2, "R", "r")])
        ensure_segment_run(self.db, "v", "L")
        # A consumer that accumulates leases (a hidden materialization) is
        # refused as soon as it holds more than the budget allows.
        stream = branch_block_stream(self.db, "v", "L", WorkingSet(2))
        with self.assertRaises(WorkingSetExceeded):
            leases = []
            while True:
                lease = stream.next()
                if lease is None:
                    break
                leases.append(lease)  # never released
        # A released lease rejects further access.
        stream = branch_block_stream(self.db, "v", "L", WorkingSet(8))
        lease = stream.next()
        lease.release()
        with self.assertRaises(LeaseExpired):
            lease.value
        with self.assertRaises(LeaseExpired):
            lease.release()
        # The bounded merge itself cannot run with a two-slot budget, and the
        # aborted scan confirms nothing.
        request = {"merge_id": "m", "volume": "v", "left_branch": "L",
                   "right_branch": "R", "mode": "auto"}
        with self.assertRaises(WorkingSetExceeded):
            bounded_arbitrate(self.db, request, WorkingSet(2))
        self.assertEqual(self.db.execute("SELECT count(*) FROM merge_segments").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM merge_contracts").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM conflict_cases").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM merge_runs").fetchone()[0], 0)

    def test_confirmed_output_survives_source_advance_and_new_merge(self):
        request = self.pair([write(1, 1, "L", "l")], [write(1, 2, "R", "r")])
        first = bounded_arbitrate(self.db, request, WorkingSet(16))
        self.assertEqual(first["decision"], "ready")
        self.assertEqual(bounded_publish(self.db, {"merge_id": "m",
                                                   "candidate_version": "merged"})["decision"],
                         "published")
        old_source = first["source_digest"]
        old_segments = self.segments("m", old_source)
        old_contract = row(self.db, "SELECT * FROM merge_contracts WHERE merge_id='m'")
        old_published = row(self.db, "SELECT * FROM published_versions WHERE version='merged'")

        # A legal event lands on one source after publication.
        self.assertEqual(register(self.db, branch("L", [write(2, 7, "late", "l")]))["decision"],
                         "accepted")

        # Re-arbitrating the old contract is stale and rewrites nothing.
        self.assertEqual(bounded_arbitrate(self.db, request, WorkingSet(16))["decision"], "stale")
        kept = row(self.db, "SELECT * FROM merge_contracts WHERE merge_id='m'")
        self.assertEqual(kept["result_digest"], old_contract["result_digest"])
        self.assertEqual(self.segments("m", old_source), old_segments)

        # A new merge gets its own coverage proof; the old one is not reused.
        second_request = {**request, "merge_id": "m2"}
        second = bounded_arbitrate(self.db, second_request, WorkingSet(16))
        self.assertEqual(second["decision"], "ready")
        self.assertNotEqual(second["source_digest"], old_source)
        old_run = self.coverage("m", old_source)
        new_run = self.coverage("m2", second["source_digest"])
        self.assertIsNotNone(new_run)
        self.assertNotEqual(new_run["left_run"], old_run["left_run"])
        self.assertEqual(bounded_publish(self.db, {"merge_id": "m2",
                                                   "candidate_version": "merged-2"})["decision"],
                         "published")
        self.assertEqual(self.segments("m2", second["source_digest"])["7"], "late")

        # The old published content is bit-for-bit unchanged and still mounts;
        # audit detects the source advance (untrusted) while the persisted
        # published payload itself still verifies intact.
        still = row(self.db, "SELECT * FROM published_versions WHERE version='merged'")
        self.assertEqual(still["blocks_json"], old_published["blocks_json"])
        self.assertEqual(still["content_digest"], old_published["content_digest"])
        self.assertEqual(still["state"], "mountable")
        self.assertEqual(inspect(self.db, "v", "merged")["blocks"], json.loads(old_published["blocks_json"]))
        old_audit = audit(self.db, "m")
        self.assertEqual(old_audit["decision"], "untrusted")
        self.assertFalse(old_audit["checks"]["source_unchanged"])
        self.assertTrue(old_audit["checks"]["published_checksum"])
        self.assertEqual(audit(self.db, "m2")["decision"], "verified")

    def test_interrupted_segment_build_resumes_without_splicing(self):
        left = [write(seq, seq % 60, f"L{seq}", "l") for seq in range(1, 601)]
        self.pair(left, [write(1, 2, "R", "r")])
        with self.assertRaises(WorkingSetExceeded):
            ensure_segment_run(self.db, "v", "L", FuseWorkingSet(blow_after=600))
        head = row(self.db, "SELECT head_digest FROM branch_heads WHERE branch='L'")
        run_id = digest({"volume": "v", "branch": "L", "head": head["head_digest"]})
        partial = row(self.db, "SELECT * FROM segment_runs WHERE run_id=?", (run_id,))
        self.assertEqual((partial["state"], partial["events_done"]), ("building", 256))

        # Resume on the same source finishes exactly where the commit stopped.
        run = ensure_segment_run(self.db, "v", "L", WorkingSet(8))
        self.assertEqual((run["state"], run["events_done"]), ("complete", 600))
        self.assertEqual(collect(branch_block_stream(self.db, "v", "L", WorkingSet(8))),
                         branch_snapshot(self.db, "v", "L")["blocks"])

        # A source advance while the build is still interrupted selects a
        # fresh run; the stale partial run is retained but never consulted.
        self.rebuild()
        self.pair(left, [write(1, 2, "R", "r")])
        with self.assertRaises(WorkingSetExceeded):
            ensure_segment_run(self.db, "v", "L", FuseWorkingSet(blow_after=600))
        head = row(self.db, "SELECT head_digest FROM branch_heads WHERE branch='L'")
        run_id = digest({"volume": "v", "branch": "L", "head": head["head_digest"]})
        self.assertEqual(register(self.db, branch("L", [write(601, 5, "late", "l")]))["decision"],
                         "accepted")
        resumed = ensure_segment_run(self.db, "v", "L", WorkingSet(8))
        self.assertNotEqual(resumed["run_id"], run_id)
        self.assertEqual((resumed["state"], resumed["events_done"]), ("complete", 601))
        stale = row(self.db, "SELECT * FROM segment_runs WHERE run_id=?", (run_id,))
        self.assertEqual((stale["state"], stale["events_done"]), ("building", 256))
        streamed = collect(branch_block_stream(self.db, "v", "L", WorkingSet(8)))
        self.assertEqual(streamed, branch_snapshot(self.db, "v", "L")["blocks"])
        self.assertEqual(streamed["5"], "late")

    def test_interrupted_scan_leaves_no_partial_output(self):
        left = [write(seq, seq % 10, f"L{seq}", "l") for seq in range(1, 31)]
        right = [write(seq, 10 + seq % 10, f"R{seq}", "r") for seq in range(1, 31)]
        request = self.pair(left, right)
        with self.assertRaises(WorkingSetExceeded):
            bounded_arbitrate(self.db, request, FuseWorkingSet(blow_kind="staging", blow_after=3))
        # The unconfirmed tail cannot pretend there are no conflicts or
        # outputs: everything the scan wrote rolled back with it.
        self.assertEqual(self.db.execute("SELECT count(*) FROM merge_segments").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM conflict_cases").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM merge_runs").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT count(*) FROM merge_contracts").fetchone()[0], 0)
        self.db.close()
        self.db = connect(self.db_path)
        report = bounded_arbitrate(self.db, request, WorkingSet(16))
        self.assertEqual(report["decision"], "ready")
        self.assert_matches_classic(request, report)

    def test_prepared_candidate_cannot_splice_new_tail(self):
        request = self.pair([write(1, 1, "L", "l")], [write(1, 2, "R", "r")])
        first = bounded_arbitrate(self.db, request, WorkingSet(16))
        prepared = bounded_publish(self.db, {"merge_id": "m", "candidate_version": "merged",
                                             "pause_before_commit": True})
        self.assertEqual(prepared["decision"], "prepared")
        old_segments = self.segments("m", first["source_digest"])

        self.assertEqual(register(self.db, branch("L", [write(2, 3, "late", "l")]))["decision"],
                         "accepted")
        # Resuming the prepared candidate against the advanced source stops.
        resumed = bounded_publish(self.db, {"merge_id": "m", "candidate_version": "merged"})
        self.assertEqual(resumed["decision"], "stale")
        self.assertEqual(inspect(self.db, "v", "merged")["decision"], "unavailable")
        tx = row(self.db, "SELECT * FROM merge_transactions WHERE merge_id='m'")
        self.assertEqual((tx["state"], tx["source_digest"]), ("prepared", first["source_digest"]))
        # Confirmed segments of the old source are not spliced with the new tail.
        self.assertEqual(self.segments("m", first["source_digest"]), old_segments)
        self.assertEqual(bounded_arbitrate(self.db, request, WorkingSet(16))["decision"], "stale")

        second = bounded_arbitrate(self.db, {**request, "merge_id": "m2"}, WorkingSet(16))
        self.assertEqual(second["decision"], "ready")
        self.assertEqual(bounded_publish(self.db, {"merge_id": "m2",
                                                   "candidate_version": "merged-2"})["decision"],
                         "published")
        self.assertEqual(inspect(self.db, "v", "merged-2")["blocks"]["3"], "late")
        self.assertEqual(inspect(self.db, "v", "merged")["decision"], "unavailable")

    def test_bounded_publish_flow_audit_and_published_version_as_base(self):
        request = self.pair([write(1, 1, "L", "l"), write(2, 4, "four", "l")],
                            [write(1, 2, "R", "r")])
        bounded_arbitrate(self.db, request, WorkingSet(16))
        first = bounded_publish(self.db, {"merge_id": "m", "candidate_version": "merged"})
        second = bounded_publish(self.db, {"merge_id": "m", "candidate_version": "merged"})
        self.assertEqual((first["decision"], second["decision"]), ("published", "published"))
        view = inspect(self.db, "v", "merged")
        self.assertEqual(view["decision"], "mountable")
        self.assertEqual(view["blocks"], {"0": "root", "1": "L", "2": "R", "4": "four",
                                          "7": "base-7"})
        self.assertEqual(audit(self.db, "m")["decision"], "verified")

        # A prepared candidate resumes to the same confirmed segments.
        self.assertEqual(register(self.db, branch("L2", [write(1, 1, "P", "p")]))["decision"],
                         "accepted")
        self.assertEqual(register(self.db, branch("R2", [write(1, 5, "Q", "q")]))["decision"],
                         "accepted")
        paused = {"merge_id": "m-pause", "volume": "v", "left_branch": "L2",
                  "right_branch": "R2", "mode": "auto"}
        bounded_arbitrate(self.db, paused, WorkingSet(16))
        self.assertEqual(bounded_publish(self.db, {"merge_id": "m-pause",
                                                   "candidate_version": "merged-pause",
                                                   "pause_before_commit": True})["decision"],
                         "prepared")
        self.assertEqual(inspect(self.db, "v", "merged-pause")["decision"], "unavailable")
        self.db.close()
        self.db = connect(self.db_path)
        self.assertEqual(bounded_publish(self.db, {"merge_id": "m-pause",
                                                   "candidate_version": "merged-pause"})["decision"],
                         "published")
        self.assertEqual(inspect(self.db, "v", "merged-pause")["blocks"]["5"], "Q")
        self.assertEqual(audit(self.db, "m-pause")["decision"], "verified")

        # The bounded-published version is indexed for lazy base readers.
        nxt = branch("next", [write(1, 9, "next", "n")], base="merged")
        nxt.pop("base_blocks")
        self.assertEqual(register(self.db, nxt)["decision"], "accepted")
        streamed = collect(branch_block_stream(self.db, "v", "next", WorkingSet(8)))
        self.assertEqual(streamed, branch_snapshot(self.db, "v", "next")["blocks"])
        self.assertEqual(streamed["4"], "four")

        self.assertEqual(rollback(self.db, {"merge_id": "m"})["decision"], "rolled_back")
        self.assertEqual(inspect(self.db, "v", "merged")["decision"], "unavailable")
        self.assertEqual(inspect(self.db, "v", "base")["decision"], "mountable")

    def test_streaming_digests_match_canonical_forms(self):
        writes = [write(1, 1, "x"), write(2, 7, "temp"),
                  {"seq": 3, "event_id": "reset", "block": 7, "op": "inherit"},
                  {"seq": 4, "event_id": "gone", "block": 0, "op": "remove"}]
        request = self.pair(writes, [write(1, 2, "R", "r")])
        # Head digest computed streaming equals the classic one-shot digest.
        classic_head = digest({"base": "base", "events": [
            (e["seq"], e["block"], e["op"], e["value"]) for e in events(self.db, "v", "L")]})
        self.assertEqual(row(self.db, "SELECT head_digest FROM branch_heads WHERE branch='L'")
                         ["head_digest"], classic_head)
        report = bounded_arbitrate(self.db, request, WorkingSet(16))
        classic = _contract(self.db, request)
        self.assertEqual(report["result_digest"], digest(classic["blocks"]))
        bounded_publish(self.db, {"merge_id": "m", "candidate_version": "merged"})
        published = row(self.db, "SELECT * FROM published_versions WHERE version='merged'")
        # The streamed persistent JSON is byte-identical to canonical(blocks).
        self.assertEqual(published["blocks_json"], canonical(classic["blocks"]))
        self.assertEqual(published["content_digest"], digest(classic["blocks"]))

    def test_publish_requires_complete_coverage_proof(self):
        request = self.pair([write(1, 1, "L", "l")], [write(1, 2, "R", "r")])
        bounded_arbitrate(self.db, request, WorkingSet(16))
        self.db.execute("DELETE FROM merge_runs")
        self.db.commit()
        current = bounded_recompute(self.db, "m")
        self.assertEqual((current["state"], current["reason"]),
                         ("invalid", "source coverage proof is incomplete"))
        self.assertEqual(bounded_publish(self.db, {"merge_id": "m",
                                                   "candidate_version": "merged"})["decision"],
                         "invalid")
        self.assertEqual(self.db.execute("SELECT count(*) FROM published_versions").fetchone()[0], 0)

        self.rebuild()
        request = self.pair([write(1, 1, "L", "l")], [write(1, 2, "R", "r")])
        report = bounded_arbitrate(self.db, request, WorkingSet(16))
        self.db.execute("UPDATE merge_segments SET value='forged' WHERE merge_id='m' AND block='1'")
        self.db.commit()
        current = bounded_recompute(self.db, "m")
        self.assertEqual((current["state"], current["reason"]),
                         ("invalid", "stored result digest does not recompute"))
        self.assertEqual(bounded_publish(self.db, {"merge_id": "m",
                                                   "candidate_version": "merged"})["decision"],
                         "invalid")
        self.assertEqual(self.db.execute("SELECT count(*) FROM published_versions").fetchone()[0], 0)

    def test_working_set_categories_are_accounted_and_released(self):
        request = self.pair([write(1, 1, "L", "l"), write(2, 7, "temp", "l"),
                             {"seq": 3, "event_id": "l-reset", "block": 7, "op": "inherit"}],
                            [write(1, 2, "R", "r")])
        ws = WorkingSet(32)
        bounded_arbitrate(self.db, request, ws)
        bounded_publish(self.db, {"merge_id": "m", "candidate_version": "merged"}, ws)
        self.assertEqual(ws.used, 0)
        self.assertEqual(ws.counts, {"blocks": 0, "ops": 0, "staging": 0})
        self.assertGreaterEqual(ws.peak_by_kind["ops"], 1)
        self.assertGreaterEqual(ws.peak_by_kind["staging"], 1)
        self.assertLessEqual(ws.peak_by_kind["blocks"], 8)
        self.assertLessEqual(ws.peak, 32)


if __name__ == "__main__":
    unittest.main()
