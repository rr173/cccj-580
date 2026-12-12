"""Subprocess worker used by test_aggregator.py to write mmap metrics.

Reads a JSON job spec on stdin and performs the metric writes with
PROMETHEUS_MULTIPROC_DIR already set in the environment, so prometheus_client
selects multiprocess mode at import time exactly as a real service worker
does.  RENDER_FAKE_PID optionally pins the mmap filename's PID, letting two
simulated containers produce identically named files in their own
directories.
"""

import json
import os
import sys


def main():
    spec = json.loads(sys.stdin.read())

    fake_pid = os.environ.get("RENDER_FAKE_PID")
    if fake_pid is not None:
        # Pin the process identifier used for mmap file naming.
        import prometheus_client.values as values_mod

        values_mod.MultiProcessValue = values_mod.MultiProcessValue(
            process_identifier=lambda: int(fake_pid)
        )
        # Recompute the module-level ValueClass with the pinned identifier.
        values_mod.ValueClass = values_mod.MultiProcessValue

    from prometheus_client import (
        CollectorRegistry,
        Counter,
        Gauge,
        Histogram,
    )
    from prometheus_client.multiprocess import MultiProcessCollector
    from prometheus_client.values import close_all_multiprocess_files

    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    from render.metrics_def import DURATION_BUCKETS

    registry = CollectorRegistry()
    MultiProcessCollector(registry, spec["inst_dir"])
    counter = Counter(
        "render_jobs_total", "help", ["status"], registry=registry
    )
    histogram = Histogram(
        "render_duration_seconds",
        "help",
        ["status"],
        buckets=DURATION_BUCKETS,
        registry=registry,
    )
    gauge = Gauge(
        "render_slot_active",
        "help",
        ["slot"],
        multiprocess_mode="livesum",
        registry=registry,
    )

    for status, amount in spec["counter_incs"]:
        counter.labels(status=status).inc(amount)
    for status, value in spec["histogram_obs"]:
        histogram.labels(status=status).observe(value)
    for slot, value in spec["slot_values"]:
        gauge.labels(slot=str(slot)).set(value)

    close_all_multiprocess_files()
    print("ok")


if __name__ == "__main__":
    main()
