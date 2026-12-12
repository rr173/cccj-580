"""Unit tests for the generation-aware aggregator's invariants.

These tests build raw multiprocess mmap directories directly (simulating
containers, including containers that reuse the same local PID) and assert:

* cumulative counters/histograms are merged across generations;
* deleting an instance directory keeps its final frozen contribution;
* the slot gauge of a dead instance disappears on the next scrape while a
  same-PID instance in another generation is unaffected;
* values never move backwards even if an mmap file is truncated/recreated;
* an aggregator restart reloads persistent state unchanged.
"""

import json
import os
import shutil
import sys
import tempfile
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, "/workspace")
sys.path.insert(0, ROOT)

from prometheus_client import (  # noqa: E402
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from prometheus_client.multiprocess import MultiProcessCollector  # noqa: E402

from render import common  # noqa: E402
from render.aggregator import GenerationAggregator  # noqa: E402
from render.metrics_def import DURATION_BUCKETS  # noqa: E402


class MmapDirBuilder:
    """Simulate one worker process writing into an instance directory.

    Runs in a separate subprocess with PROMETHEUS_MULTIPROC_DIR set before
    prometheus_client is imported: the multiprocess ValueClass is chosen once
    at import time, so it cannot be switched from within an already-running
    interpreter.  A subprocess also mirrors the real container/process
    boundary and lets two "containers" use the same local PID.
    """

    _WRITER = os.path.join(HERE, "_mmap_writer.py")

    def __init__(self, inst_dir, pid=None):
        self.inst_dir = inst_dir
        os.makedirs(inst_dir, exist_ok=True)
        self.pid = pid

    def write(self, counter_incs, histogram_obs, slot_values):
        import subprocess
        payload = {
            "inst_dir": self.inst_dir,
            "counter_incs": counter_incs,
            "histogram_obs": histogram_obs,
            "slot_values": slot_values,
        }
        env = dict(os.environ)
        env["PROMETHEUS_MULTIPROC_DIR"] = self.inst_dir
        env["PROMETHEUS_DISABLE_CREATED_SERIES"] = "true"
        env["PYTHONPATH"] = "/workspace" + os.pathsep + ROOT
        if self.pid is not None:
            env["RENDER_FAKE_PID"] = str(self.pid)
        result = subprocess.run(
            [sys.executable, self._WRITER],
            input=json.dumps(payload),
            capture_output=True,
            text=True,
            env=env,
            timeout=30,
        )
        if result.returncode != 0:
            raise AssertionError(
                f"mmap writer failed: {result.stderr}"
            )


def counter_value(flat, status="success"):
    return flat.get(
        ("render_jobs_total", json.dumps({"status": status}, sort_keys=True)),
        0.0,
    )


def hist_count(flat, status="success"):
    return flat.get(
        ("render_duration_seconds_count",
         json.dumps({"status": status}, sort_keys=True)),
        0.0,
    )


def slot_value(flat, slot):
    return flat.get(
        ("render_slot_active", json.dumps({"slot": str(slot)}, sort_keys=True)),
        0.0,
    )


def scrape(agg):
    text = generate_latest(_registry_with(agg)).decode()
    from prometheus_client.parser import text_string_to_metric_families
    flat = {}
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            key = (sample.name, json.dumps(sample.labels, sort_keys=True))
            flat[key] = sample.value
    return flat


def _registry_with(collector):
    reg = CollectorRegistry()
    reg.register(collector)
    return reg


class AggregatorInvariantTests(unittest.TestCase):
    def setUp(self):
        self.base = tempfile.mkdtemp()
        self.metrics_root = os.path.join(self.base, "metrics")
        os.makedirs(self.metrics_root)

    def tearDown(self):
        shutil.rmtree(self.base, ignore_errors=True)

    def _inst(self, generation, instance_id):
        d = os.path.join(self.metrics_root, generation, instance_id)
        os.makedirs(d, exist_ok=True)
        common.write_heartbeat(d)
        return d

    def test_cumulative_merge_across_generations_and_dir_removal(self):
        d_a = self._inst("gen-a", "inst-1")
        MmapDirBuilder(d_a).write(
            counter_incs=[("success", 3)],
            histogram_obs=[("success", 0.2), ("success", 0.25),
                           ("success", 0.28)],
            slot_values=[(0, 0), (1, 0)],
        )
        agg = GenerationAggregator(self.metrics_root, stale_after_seconds=5)
        flat = scrape(agg)
        self.assertEqual(counter_value(flat), 3.0)
        self.assertEqual(hist_count(flat), 3.0)

        # Second generation starts; same local PID name in its own directory
        # is harmless because directories are distinct.
        d_b = self._inst("gen-b", "inst-1")
        self.assertTrue(
            any(f.endswith(".db") for f in os.listdir(d_a))
        )
        MmapDirBuilder(d_b).write(
            counter_incs=[("success", 2)],
            histogram_obs=[("success", 1.0), ("success", 1.1)],
            slot_values=[(0, 1), (1, 1)],
        )
        flat = scrape(agg)
        self.assertEqual(counter_value(flat), 5.0)
        self.assertEqual(hist_count(flat), 5.0)
        # Active slots come only from the live instance.
        self.assertEqual(slot_value(flat, 0), 1.0)
        self.assertEqual(slot_value(flat, 1), 1.0)

        # Old generation seals and its directory is removed.
        common.write_sealed(d_a, "gen-a", "inst-1")
        flat = scrape(agg)
        self.assertEqual(counter_value(flat), 5.0)
        shutil.rmtree(d_a)
        flat = scrape(agg)
        # Frozen gen-a contribution (3) + gen-b (2) survives removal.
        self.assertEqual(counter_value(flat), 5.0)
        self.assertEqual(hist_count(flat), 5.0)
        self.assertGreaterEqual(
            flat.get(("render_duration_seconds_bucket",
                      json.dumps({"le": "0.3", "status": "success"},
                                 sort_keys=True)), 0.0),
            3.0,
        )

    def test_dead_instance_slots_disappear_same_pid_unaffected(self):
        # Two instances in different generations, both writing mmap files
        # named for the SAME local PID (4242).  This is the exact failure
        # mode from the problem statement: PIDs alone cannot distinguish
        # containers across generations.
        d_old = self._inst("gen-a", "host-x")
        d_new = self._inst("gen-b", "host-x")
        for d in (d_old, d_new):
            MmapDirBuilder(d, pid=4242).write(
                counter_incs=[("success", 1)],
                histogram_obs=[("success", 0.2)],
                slot_values=[(0, 1)],
            )
        # The same filename exists in both isolated directories.
        self.assertTrue(
            os.path.exists(os.path.join(d_old, "counter_4242.db"))
        )
        self.assertTrue(
            os.path.exists(os.path.join(d_new, "counter_4242.db"))
        )

        # Both live: two instances each holding slot 0 -> summed value 2.
        agg = GenerationAggregator(self.metrics_root, stale_after_seconds=5)
        flat = scrape(agg)
        self.assertEqual(slot_value(flat, 0), 2.0)
        self.assertEqual(counter_value(flat), 2.0)

        # Old instance confirms exit (seal). Its slot must vanish while its
        # counter contribution stays, and the new instance keeps its slot.
        common.write_sealed(d_old, "gen-a", "host-x")
        flat = scrape(agg)
        self.assertEqual(slot_value(flat, 0), 1.0)
        self.assertEqual(counter_value(flat), 2.0)

        # Heartbeat staleness alone (crash without seal) has the same effect.
        common.write_sealed(d_new, "gen-b", "host-x")  # cleanup for temp dir
        # Now simulate a crash: remove the seal and age the heartbeat.
        os.remove(common.sealed_path(d_new))
        old_hb = common.heartbeat_path(d_new)
        past = time.time() - 100
        os.utime(old_hb, (past, past))
        d_other = self._inst("gen-c", "host-x")
        MmapDirBuilder(d_other).write(
            counter_incs=[("success", 4)],
            histogram_obs=[("success", 0.2)] * 4,
            slot_values=[(0, 1)],
        )
        flat = scrape(agg)
        # Stale gen-b contributes no slot; only gen-c's slot remains.
        self.assertEqual(slot_value(flat, 0), 1.0)
        # But gen-b's frozen counter is still part of the total (1+1+4=6).
        self.assertEqual(counter_value(flat), 6.0)

    def test_values_never_move_backwards(self):
        d = self._inst("gen-a", "inst-1")
        MmapDirBuilder(d).write(
            counter_incs=[("success", 10)],
            histogram_obs=[("success", 0.2)] * 10,
            slot_values=[(0, 0)],
        )
        agg = GenerationAggregator(self.metrics_root, stale_after_seconds=5)
        flat = scrape(agg)
        self.assertEqual(counter_value(flat), 10.0)

        # Simulate a fresh/empty mmap directory (e.g. files recreated): the
        # stored maximum must prevent any backwards movement.
        for name in os.listdir(d):
            if name.endswith(".db"):
                os.remove(os.path.join(d, name))
        MmapDirBuilder(d).write(
            counter_incs=[("success", 2)],
            histogram_obs=[("success", 0.2)] * 2,
            slot_values=[(0, 0)],
        )
        flat = scrape(agg)
        self.assertEqual(counter_value(flat), 10.0)
        self.assertEqual(hist_count(flat), 10.0)

    def test_persistent_state_survives_aggregator_restart(self):
        d = self._inst("gen-a", "inst-1")
        MmapDirBuilder(d).write(
            counter_incs=[("success", 7)],
            histogram_obs=[("success", 0.25)] * 7,
            slot_values=[(0, 0)],
        )
        agg = GenerationAggregator(self.metrics_root, stale_after_seconds=5)
        scrape(agg)
        common.write_sealed(d, "gen-a", "inst-1")
        scrape(agg)
        shutil.rmtree(d)

        # Brand-new aggregator process: only persistent state remains.
        agg2 = GenerationAggregator(self.metrics_root, stale_after_seconds=5)
        flat = scrape(agg2)
        self.assertEqual(counter_value(flat), 7.0)
        self.assertEqual(hist_count(flat), 7.0)
        self.assertEqual(slot_value(flat, 0), 0.0)

    def test_histogram_bucket_boundaries_identical(self):
        # The acceptance contract: same buckets in both generations.
        d_a = self._inst("gen-a", "a")
        d_b = self._inst("gen-b", "b")
        MmapDirBuilder(d_a).write(
            [], [("success", 0.2)], [(0, 0)])
        MmapDirBuilder(d_b).write(
            [], [("success", 1.0)], [(0, 0)])
        agg = GenerationAggregator(self.metrics_root, stale_after_seconds=5)
        flat = scrape(agg)
        boundaries = sorted(
            float(json.loads(labels)["le"])
            for (name, labels) in flat
            if name == "render_duration_seconds_bucket"
            and json.loads(labels)["le"] != "+Inf"
        )
        self.assertEqual(boundaries, sorted(DURATION_BUCKETS))
        self.assertEqual(
            flat[("render_duration_seconds_bucket",
                  json.dumps({"le": "0.3", "status": "success"},
                             sort_keys=True))],
            1.0,
        )
        self.assertEqual(
            flat[("render_duration_seconds_bucket",
                  json.dumps({"le": "1.2", "status": "success"},
                             sort_keys=True))],
            2.0,
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
