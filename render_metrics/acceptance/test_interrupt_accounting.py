"""Verify interrupted renders are never counted and never lost.

A render whose worker is shut down before the job finishes must:
  * not increment the Counter/Histogram (only completed renders count);
  * return its claim to the pending queue so the next generation finishes it
    and counts it exactly once.

Driven with the real service subprocesses and aggregator.
"""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, "/workspace")
sys.path.insert(0, ROOT)

from prometheus_client.parser import text_string_to_metric_families  # noqa: E402

from render import common, queue as jobqueue  # noqa: E402


def boot(script, *args, extra_env=None):
    env = dict(os.environ)
    if extra_env:
        env.update(extra_env)
    return subprocess.Popen(
        [sys.executable, "-I", os.path.join(ROOT, "bootstrap.py"), script, *args],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.STDOUT,
        env=env,
    )


def scrape(port):
    with urllib.request.urlopen(
        f"http://127.0.0.1:{port}/metrics", timeout=5
    ) as resp:
        text = resp.read().decode()
    out = {}
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            out[(sample.name, json.dumps(sample.labels, sort_keys=True))] = sample.value
    return out


def counter(port, status="success"):
    return scrape(port).get(
        ("render_jobs_total", json.dumps({"status": status}, sort_keys=True)),
        0.0,
    )


def main():
    base = tempfile.mkdtemp(prefix="render-interrupt-")
    metrics_root = os.path.join(base, "metrics")
    queue_root = os.path.join(base, "queue")
    os.makedirs(metrics_root)
    port = 19300
    procs = []
    try:
        agg = boot(
            "render/aggregator.py",
            "--metrics-root", metrics_root,
            "--port", str(port),
            "--stale-after", "1.5",
        )
        procs.append(agg)
        # Wait for readiness.
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                scrape(port)
                break
            except OSError:
                time.sleep(0.2)

        svc = boot(
            "render/service.py",
            "--metrics-root", metrics_root,
            "--queue-root", queue_root,
            "--generation", "gen-a",
            "--instance-id", "a1",
            "--workers", "1",
            "--heartbeat-interval", "0.2",
            # gen-b is the takeover generation, so a job interrupted during
            # the rollover is redirected to gen-b.
            extra_env={"RENDER_TAKEOVER_GENERATION": "gen-b"},
        )
        procs.append(svc)
        time.sleep(1.0)

        # One long job (5s); terminate the instance well before it finishes.
        job_id = jobqueue.submit_job(
            queue_root, "gen-a", duration=5.0, job_id="long-1"
        )
        time.sleep(1.0)  # let the worker claim and start rendering
        svc.terminate()
        svc.wait(timeout=30)

        # The interrupted render must not have been counted.
        assert counter(port) == 0.0, counter(port)
        # The job must be back in the pending queue, not stuck in processing.
        pending = os.path.join(queue_root, "queue", f"{job_id}.json")
        processing = os.path.join(queue_root, "processing", f"{job_id}.json")
        assert os.path.exists(pending), "interrupted job not re-queued"
        assert not os.path.exists(processing), "job stuck in processing"
        print("interrupted render uncounted and re-queued OK")

        # New generation picks the released job up and completes it.
        svc2 = boot(
            "render/service.py",
            "--metrics-root", metrics_root,
            "--queue-root", queue_root,
            "--generation", "gen-b",
            "--instance-id", "b1",
            "--workers", "1",
            "--heartbeat-interval", "0.2",
        )
        procs.append(svc2)
        jobqueue.wait_for_results(queue_root, [job_id], timeout=30)
        # Allow a scrape cycle.
        deadline = time.time() + 10
        while time.time() < deadline and counter(port) != 1.0:
            time.sleep(0.2)
        assert counter(port) == 1.0, counter(port)
        # Exactly one result record, no failure.
        done = os.listdir(os.path.join(queue_root, "done"))
        assert done == [f"{job_id}.json"], done
        failed_dir = os.path.join(queue_root, "failed")
        assert not os.path.exists(failed_dir) or not os.listdir(failed_dir)
        print("re-queued render completed by gen-b and counted exactly once OK")
        print("INTERRUPT ACCOUNTING TEST PASSED")
    finally:
        for p in procs:
            if p.poll() is None:
                p.terminate()
        for p in procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
        shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    main()
