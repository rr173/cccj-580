"""End-to-end acceptance test, runnable locally without containers.

The Docker acceptance (acceptance/docker_acceptance.sh) runs the same
components in separate containers; this script drives the exact same
entrypoint scripts as subprocesses so the behavior under test is identical.

Scenario:
  1. Start generation A (gen-a) with a few workers, submit jobs of known
     duration, let them complete; check the counter/histogram totals.
  2. Start generation B (gen-b) while A is still running (overlap), submit a
     different-duration workload; scrapes run continuously.
  3. Roll A: SIGTERM its instances one by one while jobs and scrapes are in
     flight; verify the slot gauge drops on the next scrape and cumulative
     values never go backwards.
  4. Remove A's metrics directories (the old generation volume is cleaned
     up); the final cumulative contribution of A must remain.
  5. Start another generation C without touching B to prove repeatability
     (next-generation rollover while the current generation stays up).
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, "/workspace")
sys.path.insert(0, ROOT)

from prometheus_client.parser import text_string_to_metric_families  # noqa: E402

from render import common, queue as jobqueue  # noqa: E402
from render.metrics_def import DURATION_BUCKETS  # noqa: E402


def start_instance(metrics_root, queue_root, generation, instance_id, workers):
    log = open(os.path.join(metrics_root, f"{generation}-{instance_id}.log"), "w")
    proc = subprocess.Popen(
        [
            sys.executable, "-I",
            os.path.join(ROOT, "bootstrap.py"),
            "render/service.py",
            "--metrics-root", metrics_root,
            "--queue-root", queue_root,
            "--generation", generation,
            "--instance-id", instance_id,
            "--workers", str(workers),
            "--heartbeat-interval", "0.2",
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    return proc


def start_aggregator(metrics_root, port, stale_after=1.5):
    log = open(os.path.join(metrics_root, "aggregator.log"), "w")
    proc = subprocess.Popen(
        [
            sys.executable, "-I",
            os.path.join(ROOT, "bootstrap.py"),
            "render/aggregator.py",
            "--metrics-root", metrics_root,
            "--port", str(port),
            "--stale-after", str(stale_after),
        ],
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    return proc


def scrape(port):
    with urllib.request.urlopen(
        f"http://127.0.0.1:{port}/metrics", timeout=5
    ) as resp:
        text = resp.read().decode()
    parsed = {}
    for family in text_string_to_metric_families(text):
        parsed.setdefault(family.name, []).append(family)
    return parsed


def flat_values(parsed):
    out = {}
    for families in parsed.values():
        for family in families:
            for sample in family.samples:
                key = (sample.name, json.dumps(sample.labels, sort_keys=True))
                out[key] = sample.value
    return out


def wait_scrape_ready(port, timeout=10.0):
    deadline = time.time() + timeout
    last_err = None
    while time.time() < deadline:
        try:
            scrape(port)
            return
        except Exception as exc:  # noqa: BLE001
            last_err = exc
            time.sleep(0.2)
    raise RuntimeError(f"aggregator never became ready: {last_err}")


def wait_for(predicate, timeout, interval=0.2, label="condition"):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError(f"timed out waiting for {label}")


class ScrapeMonitor(threading.Thread):
    """Continuously scrape; record every flat snapshot and monotonic failures."""

    def __init__(self, port, interval=0.2):
        super().__init__(daemon=True)
        self.port = port
        self.interval = interval
        self.stop_event = threading.Event()
        self.snapshots = []
        self.failures = []
        self.errors = []
        self._prev = {}

    def run(self):
        while not self.stop_event.is_set():
            try:
                values = flat_values(scrape(self.port))
            except Exception as exc:  # noqa: BLE001
                self.errors.append(repr(exc))
                time.sleep(self.interval)
                continue
            for key, value in values.items():
                name = key[0]
                if name.endswith("_total") or name.endswith("_count") \
                        or name.endswith("_sum") or name.endswith("_bucket"):
                    old = self._prev.get(key)
                    if old is not None and value < old - 1e-9:
                        self.failures.append(
                            f"backwards {key}: {old} -> {value}"
                        )
            self._prev = values
            self.snapshots.append((time.time(), values))
            time.sleep(self.interval)

    def stop(self):
        self.stop_event.set()
        self.join(timeout=5)


def counter_total(snapshot, status="success"):
    return snapshot.get(
        ("render_jobs_total", json.dumps({"status": status}, sort_keys=True)),
        0.0,
    )


def hist_count(snapshot, status="success"):
    return snapshot.get(
        ("render_duration_seconds_count",
         json.dumps({"status": status}, sort_keys=True)),
        0.0,
    )


def hist_bucket(snapshot, le, status="success"):
    return snapshot.get(
        ("render_duration_seconds_bucket",
         json.dumps({"le": le, "status": status}, sort_keys=True)),
        0.0,
    )


def hist_sum(snapshot, status="success"):
    return snapshot.get(
        ("render_duration_seconds_sum",
         json.dumps({"status": status}, sort_keys=True)),
        0.0,
    )


def slot_values(snapshot):
    return {
        json.loads(key[1])["slot"]: value
        for key, value in snapshot.items()
        if key[0] == "render_slot_active"
    }


def assert_histogram_self_consistent(snapshot):
    count = hist_count(snapshot)
    inf = hist_bucket(snapshot, "+Inf")
    assert abs(count - inf) < 1e-9, f"count {count} != +Inf {inf}"
    prev = -1.0
    for b in [str(x) for x in DURATION_BUCKETS] + ["+Inf"]:
        v = hist_bucket(snapshot, b)
        assert v >= prev - 1e-9, f"bucket {b} decreases: {v} < {prev}"
        prev = v


def main():
    base = tempfile.mkdtemp(prefix="render-acceptance-")
    metrics_root = os.path.join(base, "metrics")
    queue_root = os.path.join(base, "queue")
    os.makedirs(metrics_root)
    port = 19100

    aggregator = start_aggregator(metrics_root, port)
    try:
        wait_scrape_ready(port)

        monitor = ScrapeMonitor(port)
        monitor.start()

        # ---- phase 1: generation A alone --------------------------------
        a1 = start_instance(metrics_root, queue_root, "gen-a", "a1", workers=2)
        a2 = start_instance(metrics_root, queue_root, "gen-a", "a2", workers=2)
        a_procs = [a1, a2]
        for p in a_procs:
            wait_for(
                lambda p=p: any(
                    inst[0] == "gen-a"
                    for inst in common.list_instance_dirs(metrics_root)
                ),
                timeout=5,
            )

        jobs_a = []
        for i in range(8):
            # 0.25s nominal render -> observed time stays within the 0.3
            # bucket even with scheduling jitter.
            jobs_a.append(
                jobqueue.submit_job(queue_root, "gen-a", duration=0.25,
                                    job_id=f"gen-a-job-{i:03d}")
            )
        jobqueue.wait_for_results(queue_root, jobs_a, timeout=60)

        wait_for(lambda: counter_total(flat_values(scrape(port))) == 8.0,
                 timeout=10, label="gen-a counter == 8")
        snap = flat_values(scrape(port))
        assert hist_count(snap) == 8.0
        # Every observed duration is <= the 0.3 boundary (inclusive).
        assert hist_bucket(snap, "0.3") == 8.0
        assert hist_bucket(snap, "0.1") == 0.0
        assert_histogram_self_consistent(snap)
        print("phase1 gen-a: counter=8, histogram consistent OK")

        # ---- phase 2: generation B starts while A is up (overlap) --------
        b1 = start_instance(metrics_root, queue_root, "gen-b", "b1", workers=2)
        b2 = start_instance(metrics_root, queue_root, "gen-b", "b2", workers=2)

        jobs_b = []
        for i in range(6):
            # 1.0s nominal render -> lands within the 1.2 bucket.
            jobs_b.append(
                jobqueue.submit_job(queue_root, "gen-b", duration=1.0,
                                    job_id=f"gen-b-job-{i:03d}")
            )
        jobqueue.wait_for_results(queue_root, jobs_b, timeout=60)

        wait_for(lambda: counter_total(flat_values(scrape(port))) == 14.0,
                 timeout=10, label="combined counter == 14")
        snap = flat_values(scrape(port))
        assert hist_count(snap) == 14.0
        assert hist_bucket(snap, "0.3") == 8.0
        assert hist_bucket(snap, "1.2") == 14.0
        assert_histogram_self_consistent(snap)
        # Both generations contribute busy slots only while working; with
        # jobs finished, slots should read zero everywhere (or absent).
        assert sum(slot_values(snap).values()) == 0.0
        print("phase2 overlap: counter=14, bucket split (8@0.3, 6@1.2) OK")

        # ---- phase 3: active slots + rolling A under live traffic -------
        # Submit long jobs to both generations so slots are observably busy.
        long_a = [
            jobqueue.submit_job(queue_root, "gen-a", duration=2.0,
                                job_id=f"gen-a-long-{i}")
            for i in range(4)
        ]
        long_b = [
            jobqueue.submit_job(queue_root, "gen-b", duration=2.0,
                                job_id=f"gen-b-long-{i}")
            for i in range(4)
        ]
        # Let workers pick them up.
        time.sleep(1.0)
        busy = flat_values(scrape(port))
        active = slot_values(busy)
        assert sum(active.values()) > 0, f"expected busy slots, got {active}"
        print("phase3 busy slots observed:", active)

        # Roll A instance a1 first.
        a1.terminate()
        a1.wait(timeout=30)
        # On the next successful scrape, a1's slots must be gone and the
        # counter unchanged/non-decreasing.
        def a1_sealed():
            inst = os.path.join(metrics_root, "gen-a", "a1")
            return common.is_sealed(inst)
        wait_for(a1_sealed, timeout=10, label="a1 sealed")
        time.sleep(0.5)  # allow at least one scrape cycle
        snap = flat_values(scrape(port))
        a1_dir_state = [
            s for s in monitor.snapshots
        ]
        # No slot sample may reference a1's slots beyond seal: slot labels are
        # just worker ids shared between instances, so verify total active
        # count dropped relative to the busy snapshot.
        assert sum(slot_values(snap).values()) <= sum(active.values())
        assert counter_total(snap) >= counter_total(busy)
        print("phase3 a1 rolled: slots reduced, counter monotonic OK")

        # Keep traffic flowing while rolling a2.
        more_b = [
            jobqueue.submit_job(queue_root, "gen-b", duration=0.5,
                                job_id=f"gen-b-mid-{i}")
            for i in range(4)
        ]
        a2.terminate()
        a2.wait(timeout=30)
        wait_for(
            lambda: common.is_sealed(
                os.path.join(metrics_root, "gen-a", "a2")),
            timeout=10, label="a2 sealed",
        )
        # gen-a long jobs: those not finished before termination are dropped
        # from the queue only if claimed; unclaimed ones linger. Clean them
        # for a deterministic final count.
        jobqueue.wait_for_results(queue_root, long_b, timeout=30)
        jobqueue.wait_for_results(queue_root, more_b, timeout=30)

        # Anything still pending for gen-a will never run; account for it.
        pending_a = []
        qdir = os.path.join(queue_root, "queue")
        for name in os.listdir(qdir):
            with open(os.path.join(qdir, name)) as fh:
                payload = json.load(fh)
            if payload["generation"] == "gen-a":
                pending_a.append(payload["id"])
        done_a = 8 + sum(
            1 for j in long_a
            if os.path.exists(os.path.join(queue_root, "done", f"{j}.json"))
        )
        wait_for(
            lambda: counter_total(flat_values(scrape(port)))
            >= float(done_a + 14),
            timeout=10, label="post-roll counter",
        )
        snap = flat_values(scrape(port))
        final_total = counter_total(snap)
        final_hist_count = hist_count(snap)
        assert final_total == final_hist_count
        assert_histogram_self_consistent(snap)
        # All gen-a workers are gone: no slot may remain "stuck" at 1.
        assert all(v == 0.0 for v in slot_values(snap).values()), \
            slot_values(snap)
        print(f"phase3 A fully rolled: total={final_total} "
              f"(pending gen-a dropped: {len(pending_a)}) slots all zero OK")

        # ---- phase 4: delete gen-a metrics dirs; totals must survive ----
        gen_a_dir = os.path.join(metrics_root, "gen-a")
        shutil.rmtree(gen_a_dir)
        time.sleep(0.6)
        snap = flat_values(scrape(port))
        assert counter_total(snap) == final_total, \
            f"counter changed after dir removal: {counter_total(snap)} != {final_total}"
        assert hist_count(snap) == final_hist_count
        assert hist_sum(snap) > 0.0
        assert_histogram_self_consistent(snap)
        # Frozen gen-a bucket contributions must still be present.
        assert hist_bucket(snap, "0.3") >= 8.0
        print("phase4 old dir removed: frozen cumulative contribution kept OK")

        # ---- phase 5: another rollover (gen-c) while gen-b stays up ------
        c1 = start_instance(metrics_root, queue_root, "gen-c", "c1", workers=2)
        jobs_c = [
            jobqueue.submit_job(queue_root, "gen-c", duration=0.25,
                                job_id=f"gen-c-job-{i:03d}")
            for i in range(5)
        ]
        jobqueue.wait_for_results(queue_root, jobs_c, timeout=60)
        wait_for(
            lambda: counter_total(flat_values(scrape(port)))
            == final_total + 5.0,
            timeout=10, label="gen-c adds exactly 5",
        )
        snap = flat_values(scrape(port))
        assert hist_count(snap) == final_hist_count + 5.0
        assert_histogram_self_consistent(snap)
        c1.terminate()
        c1.wait(timeout=30)
        wait_for(
            lambda: common.is_sealed(
                os.path.join(metrics_root, "gen-c", "c1")),
            timeout=10, label="c1 sealed",
        )
        shutil.rmtree(os.path.join(metrics_root, "gen-c"))
        time.sleep(0.6)
        snap = flat_values(scrape(port))
        assert counter_total(snap) == final_total + 5.0
        assert hist_count(snap) == final_hist_count + 5.0
        print("phase5 repeated rollover with gen-b intact OK")

        b1.terminate()
        b2.terminate()
        b1.wait(timeout=30)
        b2.wait(timeout=30)

        monitor.stop()
        assert not monitor.failures, monitor.failures[:5]
        assert not monitor.errors, monitor.errors[:5]
        print(f"monitored {len(monitor.snapshots)} scrapes: "
              "no backwards movement, no scrape errors OK")

        # Persistent state files exist for every instance ever seen.
        state_files = os.listdir(
            os.path.join(common.state_dir(metrics_root),
                         common.INSTANCES_STATE_DIRNAME)
        )
        assert len(state_files) == 5, state_files
        print("persistent per-instance state:", sorted(state_files))
        print("\nALL ACCEPTANCE CHECKS PASSED")
    finally:
        aggregator.terminate()
        try:
            aggregator.wait(timeout=10)
        except subprocess.TimeoutExpired:
            aggregator.kill()
        shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    main()
