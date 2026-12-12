"""Regression tests for group commit and the preempt contention /
half-WAL-failure guarantees added for the takeover performance work."""

import os
import shutil
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))

from san.engine import Engine  # noqa: E402
from san.errors import ApiError  # noqa: E402


class GroupCommitBase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="san-gc-test-")
        self.engine = Engine(
            self.dir, fsync=True,
            group_linger_ms=20.0, group_idle_ms=2.0,
        )
        self.engine.start()

    def tearDown(self):
        try:
            self.engine.close()
        finally:
            shutil.rmtree(self.dir, ignore_errors=True)

    def trio(self, prefix):
        ids = ["%s-A" % prefix, "%s-B" % prefix, "%s-C" % prefix]
        for vid in ids:
            self.engine.create_volume(vid)
            self.engine.register(vid, "oldhost", "shared-old")
        return ids


class OverlappingPreemptTests(GroupCommitBase):
    def test_concurrent_overlap_one_winner_and_no_commit_consumed(self):
        ids = self.trio("ov")
        before = self.engine.commit
        outcomes = {}
        barrier = threading.Barrier(2)

        def fire(tag, port, new_key, vols):
            barrier.wait()
            try:
                outcomes[tag] = self.engine.preempt(
                    port, "shared-old", new_key,
                    [{"id": v, "expected_generation": 1} for v in vols],
                )
            except ApiError as exc:
                outcomes[tag] = exc

        t_ab = threading.Thread(
            target=fire, args=("AB", "standby-A", "new-A", [ids[0], ids[1]]))
        t_bc = threading.Thread(
            target=fire, args=("BC", "standby-B", "new-B", [ids[1], ids[2]]))
        t_ab.start(); t_bc.start(); t_ab.join(); t_bc.join()

        winners = [tag for tag, out in outcomes.items() if isinstance(out, dict)]
        losers = [(tag, out) for tag, out in outcomes.items() if isinstance(out, ApiError)]
        self.assertEqual(len(winners), 1, outcomes)
        self.assertEqual(len(losers), 1, outcomes)
        self.assertIn(losers[0][1].code, ("generation_mismatch", "key_mismatch"))

        # The loser validated before assigning a commit number.
        self.assertEqual(self.engine.commit, before + 1)

        win_tag = winners[0]
        if win_tag == "AB":
            win_port, win_new, win_pair, lone = (
                "standby-A", "new-A", [ids[0], ids[1]], ids[2])
        else:
            win_port, win_new, win_pair, lone = (
                "standby-B", "new-B", [ids[1], ids[2]], ids[0])

        for vid in win_pair:
            vol = self.engine.get_volume(vid)
            self.assertEqual(vol["generation"], 2)
            self.assertEqual(vol["ports"], {win_port: {"key": win_new}})
            self.assertEqual(vol["reservation"],
                             {"type": "exclusive_write", "holder": win_port})

        lone_vol = self.engine.get_volume(lone)
        self.assertEqual(lone_vol["generation"], 1)
        self.assertEqual(lone_vol["ports"], {"oldhost": {"key": "shared-old"}})
        self.assertIsNone(lone_vol["reservation"])

    def test_key_only_race_also_single_winner(self):
        ids = self.trio("kr")
        before = self.engine.commit
        outcomes = {}
        barrier = threading.Barrier(2)

        def fire(tag, port, new_key, vols):
            barrier.wait()
            try:
                outcomes[tag] = self.engine.preempt(
                    port, "shared-old", new_key, vols)
            except ApiError as exc:
                outcomes[tag] = exc

        threads = [
            threading.Thread(target=fire, args=("AB", "pA", "nA", [ids[0], ids[1]])),
            threading.Thread(target=fire, args=("BC", "pB", "nB", [ids[1], ids[2]])),
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(sum(isinstance(o, dict) for o in outcomes.values()), 1)
        self.assertEqual(self.engine.commit, before + 1)


class CoalescingTests(GroupCommitBase):
    def test_one_wave_of_sixteen_is_one_sync_group(self):
        pairs = []
        for i in range(16):
            dv, xv = "d%02d" % i, "x%02d" % i
            self.engine.create_volume(dv)
            self.engine.create_volume(xv)
            self.engine.register(dv, "legacy", "old-%02d" % i)
            self.engine.register(xv, "legacy", "old-%02d" % i)
            pairs.append((dv, xv, i))

        batches_before = self.engine.gc_batches
        syncs_before = self.engine.gc_sync_calls
        results = []
        errors = []
        barrier = threading.Barrier(16)

        def worker(dv, xv, i):
            barrier.wait()
            try:
                results.append(self.engine.preempt(
                    "taker-%02d" % i, "old-%02d" % i, "new-%02d" % i, [dv, xv]))
            except Exception as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=p) for p in pairs]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(results), 16)
        commits = [r["commit"] for r in results]
        self.assertEqual(len(set(commits)), 16)
        # The whole concurrent wave is coalesced into very few fsync groups
        # (exactly one on an unloaded machine; bounded for loaded CI).
        self.assertLessEqual(self.engine.gc_batches - batches_before, 3)
        self.assertLessEqual(self.engine.gc_sync_calls - syncs_before, 3)
        self.assertLess(self.engine.gc_sync_calls - syncs_before, 16)
        for dv, xv, i in pairs:
            for vid in (dv, xv):
                vol = self.engine.get_volume(vid)
                self.assertEqual(vol["generation"], 2)
                self.assertEqual(vol["ports"], {"taker-%02d" % i: {"key": "new-%02d" % i}})


class _HalfWriteFH:
    """File wrapper that simulates a write landing only half the bytes once."""

    def __init__(self, real):
        self._real = real
        self.armed = True

    def write(self, blob):
        if self.armed:
            self.armed = False
            half = len(blob) // 2
            self._real.write(blob[:half])
            return half
        return self._real.write(blob)

    def tell(self):
        return self._real.tell()

    def seek(self, offset):
        return self._real.seek(offset)

    def fileno(self):
        return self._real.fileno()

    def close(self):
        return self._real.close()

    @property
    def closed(self):
        return self._real.closed


class HalfWriteFailureTests(unittest.TestCase):
    def test_half_written_preempt_errors_state_unchanged_retry_survives_restart(self):
        directory = tempfile.mkdtemp(prefix="san-half-")
        engine = Engine(directory, fsync=True, group_linger_ms=5, group_idle_ms=1)
        engine.start()
        try:
            for vid in ("hA", "hB"):
                engine.create_volume(vid)
                engine.register(vid, "oldhost", "half-old")
            before_commit = engine.commit
            for vid in ("hA", "hB"):
                self.assertEqual(engine.get_volume(vid)["generation"], 1)

            # Arm the one-shot half-write fault on the active WAL handle.
            engine._active_fh = _HalfWriteFH(engine._active_fh)

            with self.assertRaises(ApiError) as ctx:
                engine.preempt("taker", "half-old", "half-new", ["hA", "hB"])
            self.assertEqual(ctx.exception.status, 500)
            self.assertEqual(ctx.exception.code, "wal_write_failed")

            self.assertEqual(engine.commit, before_commit)
            for vid in ("hA", "hB"):
                vol = engine.get_volume(vid)
                self.assertEqual(vol["generation"], 1)
                self.assertEqual(vol["ports"], {"oldhost": {"key": "half-old"}})
                self.assertIsNone(vol["reservation"])

            # Fault is one-shot: online retry succeeds.
            result = engine.preempt("taker", "half-old", "half-new", ["hA", "hB"])
            self.assertEqual(result["commit"], before_commit + 1)
            for vid in ("hA", "hB"):
                vol = engine.get_volume(vid)
                self.assertEqual(vol["generation"], 2)
                self.assertEqual(vol["ports"], {"taker": {"key": "half-new"}})
                self.assertEqual(vol["reservation"],
                                 {"type": "exclusive_write", "holder": "taker"})
        finally:
            engine.close()

        # Restart and recover: the failed attempt left no committed trace and
        # the successful retry is durable with exactly one generation bump.
        reopened = Engine(directory, fsync=False)
        report = reopened.start()
        self.assertTrue(report["ok"], report)
        self.assertEqual(report["invalidated_txns"], [])
        for vid in ("hA", "hB"):
            vol = reopened.get_volume(vid)
            self.assertEqual(vol["generation"], 2)
            self.assertEqual(vol["ports"], {"taker": {"key": "half-new"}})
            self.assertEqual(vol["reservation"],
                             {"type": "exclusive_write", "holder": "taker"})
        reopened.close()
        shutil.rmtree(directory, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
