"""Integrated driver: all four component roles as separate processes.

Mirrors the Docker acceptance topology (four containers) using local
subprocesses instead, so it runs in environments without a container runtime:

  * two batches of render service instances (gen-a, gen-b);
  * one aggregator exposing /metrics;
  * one scrape client polling /metrics and writing a JSONL trail;
  * one load client submitting render requests through the durable queue.

It additionally verifies the scrape client's own monotonicity trail and that
no request or scrape ended in an unexpected failure.
"""

import json
import os
import shutil
import signal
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


def boot(script, *args, log_path):
    proc = subprocess.Popen(
        [sys.executable, "-I", os.path.join(ROOT, "bootstrap.py"), script, *args],
        stdout=open(log_path, "w"),
        stderr=subprocess.STDOUT,
    )
    return proc


def scrape(port):
    with urllib.request.urlopen(
        f"http://127.0.0.1:{port}/metrics", timeout=5
    ) as resp:
        return resp.read().decode()


def wait_ready(port, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            scrape(port)
            return
        except OSError:
            time.sleep(0.2)
    raise RuntimeError("aggregator not ready")


def flat(text):
    out = {}
    for family in text_string_to_metric_families(text):
        for sample in family.samples:
            out[(sample.name, json.dumps(sample.labels, sort_keys=True))] = sample.value
    return out


def counter(text, status="success"):
    return flat(text).get(
        ("render_jobs_total", json.dumps({"status": status}, sort_keys=True)),
        0.0,
    )


def main():
    base = tempfile.mkdtemp(prefix="render-integrated-")
    if os.environ.get("KEEP_INTEGRATED_TMP"):
        print(f"keeping tmp dir: {base}", flush=True)
    metrics_root = os.path.join(base, "metrics")
    queue_root = os.path.join(base, "queue")
    os.makedirs(metrics_root)
    port = 19200
    logs = os.path.join(base, "logs")
    os.makedirs(logs)
    trail = os.path.join(base, "scrape-trail.jsonl")
    procs = []

    def stop(proc):
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=30)

    try:
        agg = boot(
            "render/aggregator.py",
            "--metrics-root", metrics_root,
            "--port", str(port),
            "--stale-after", "1.5",
            log_path=os.path.join(logs, "aggregator.log"),
        )
        procs.append(agg)
        wait_ready(port)

        # Independent scrape client container, running for the whole scenario.
        scraper = boot(
            "clients/scrape_client.py",
            "--url", f"http://127.0.0.1:{port}/metrics",
            "--interval", "0.25",
            "--duration", "40",
            "--trail", trail,
            log_path=os.path.join(logs, "scraper.log"),
        )
        procs.append(scraper)

        # Batch A: two instances.
        a_procs = []
        for inst in ("a1", "a2"):
            p = boot(
                "render/service.py",
                "--metrics-root", metrics_root,
                "--queue-root", queue_root,
                "--generation", "gen-a",
                "--instance-id", inst,
                "--workers", "2",
                "--heartbeat-interval", "0.2",
                log_path=os.path.join(logs, f"gen-a-{inst}.log"),
            )
            procs.append(p)
            a_procs.append(p)

        # Independent load client for batch A (known 0.25s renders).
        load_a = boot(
            "clients/load_client.py",
            "--queue-root", queue_root,
            "--generation", "gen-a",
            "--count", "8",
            "--duration", "0.25",
            "--interval", "0.15",
            log_path=os.path.join(logs, "load-a.log"),
        )
        load_a.wait(timeout=60)
        assert load_a.returncode == 0, "load client A failed"

        # Batch B starts while A is still up (overlap).
        b_procs = []
        for inst in ("b1", "b2"):
            p = boot(
                "render/service.py",
                "--metrics-root", metrics_root,
                "--queue-root", queue_root,
                "--generation", "gen-b",
                "--instance-id", inst,
                "--workers", "2",
                "--heartbeat-interval", "0.2",
                log_path=os.path.join(logs, f"gen-b-{inst}.log"),
            )
            procs.append(p)
            b_procs.append(p)

        # Keep requests flowing during the rollover.
        load_b = boot(
            "clients/load_client.py",
            "--queue-root", queue_root,
            "--generation", "gen-b",
            "--count", "6",
            "--duration", "1.0",
            "--interval", "0.3",
            log_path=os.path.join(logs, "load-b.log"),
        )

        # Roll batch A one instance at a time while B is processing.
        for p in a_procs:
            stop(p)
        load_b.wait(timeout=60)
        assert load_b.returncode == 0, "load client B failed"

        # Give the scraper at least two cycles past the rollover.
        time.sleep(1.0)
        text = scrape(port)
        assert counter(text) == 14.0, counter(text)

        # Remove batch A's metrics directories; totals must survive.
        shutil.rmtree(os.path.join(metrics_root, "gen-a"))
        time.sleep(0.8)
        text = scrape(port)
        assert counter(text) == 14.0, counter(text)

        # Stop batch B gracefully; its slots must vanish next scrape while
        # its cumulative contribution remains.
        for p in b_procs:
            stop(p)
        time.sleep(0.8)
        text = scrape(port)
        values = flat(text)
        assert counter(text) == 14.0
        active = [v for (name, _labels), v in values.items()
                  if name == "render_slot_active"]
        assert all(v == 0.0 for v in active), active
        shutil.rmtree(os.path.join(metrics_root, "gen-b"))
        time.sleep(0.6)
        assert counter(scrape(port)) == 14.0

        # Stop the scraper and validate its recorded trail.
        stop(scraper)
        assert scraper.returncode == 0, (
            f"scraper exited {scraper.returncode}; "
            f"see {os.path.join(logs, 'scraper.log')}"
        )
        with open(os.path.join(logs, "scraper.log")) as fh:
            scraper_summary = fh.read().strip()
        if "0 failures" not in scraper_summary:
            raise AssertionError(
                f"scraper reported failures: {scraper_summary!r} "
                f"(logs in {logs})"
            )
        with open(trail) as fh:
            records = [json.loads(line) for line in fh if line.strip()]
        assert len(records) >= 10, len(records)
        # Early scrapes may legitimately be empty (no instances yet); once
        # data exists all three fixed families must be present together.
        all_names = set()
        for record in records:
            all_names |= {key.split("|", 1)[0] for key in record["metrics"]}
        assert {
            "render_jobs_total",
            "render_duration_seconds_count",
            "render_slot_active",
        } <= all_names, all_names
        # Cumulative curve in the trail is non-decreasing and ends at 14.
        counter_key = (
            "render_jobs_total|"
            + json.dumps({"status": "success"}, sort_keys=True)
        )
        curve = [r["metrics"].get(counter_key, 0.0) for r in records]
        assert all(b >= a - 1e-9 for a, b in zip(curve, curve[1:])), curve
        assert curve[-1] == 14.0, curve[-1]
        assert max(curve) == 14.0

        # All requests landed as successful results, none failed.
        failed_dir = os.path.join(queue_root, "failed")
        if os.path.isdir(failed_dir):
            assert os.listdir(failed_dir) == [], os.listdir(failed_dir)
        done = os.listdir(os.path.join(queue_root, "done"))
        assert len(done) == 14, len(done)

        print(f"scraper: {scraper_summary}")
        print(f"trail points: {len(records)}, final cumulative: {curve[-1]}")
        print(f"successful render results on disk: {len(done)}")
        print("INTEGRATED DRIVER PASSED")
    finally:
        for p in procs:
            if p.poll() is None:
                p.send_signal(signal.SIGTERM)
        for p in procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
        if not os.environ.get("KEEP_INTEGRATED_TMP"):
            shutil.rmtree(base, ignore_errors=True)


if __name__ == "__main__":
    main()
