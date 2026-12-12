"""Metrics scrape client.

Runs in its own container. Polls the aggregator's ``/metrics`` endpoint at a
fixed cadence, parses the Prometheus text format, and verifies on every
scrape that:

* the HTTP request itself succeeds (no unexpected failures);
* Counter and Histogram cumulative series never move backwards;
* every histogram's internal invariants hold
  (``_count`` equals the +Inf bucket and is >= every other bucket,
   buckets non-decreasing in ``le``).

Each scrape is appended to a JSONL trail used by the acceptance checks.
"""

import argparse
import json
import os
import signal
import sys
import time
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from bootstrap import apply_bootstrap_paths  # noqa: E402

apply_bootstrap_paths()

from prometheus_client.parser import text_string_to_metric_families  # noqa: E402


def fetch_metrics(url, timeout=5.0):
    req = urllib.request.Request(url, headers={"Accept": "text/plain"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if resp.status != 200:
            raise RuntimeError(f"unexpected HTTP status {resp.status}")
        return resp.read().decode("utf-8")


def parse_metrics(text):
    """Return {family: {'type': ..., 'series': [{labels, samples: {name:v}}]}}."""
    out = {}
    for family in text_string_to_metric_families(text):
        entry = out.setdefault(family.name, {"type": family.type, "series": []})
        grouped = {}
        for sample in family.samples:
            key = json.dumps(
                {k: v for k, v in sample.labels.items() if k != "le"},
                sort_keys=True,
            )
            series = grouped.setdefault(
                key,
                {"labels": {k: v for k, v in sample.labels.items() if k != "le"},
                 "values": {}},
            )
            if sample.name.endswith("_bucket"):
                series["values"][f"bucket:{sample.labels['le']}"] = sample.value
            else:
                series["values"][sample.name] = sample.value
        entry["series"] = list(grouped.values())
    return out


def flatten_series(parsed):
    """Flatten to {metric_sample_name_with_labels: value} for monotonic checks."""
    flat = {}
    for family, entry in parsed.items():
        for series in entry["series"]:
            labels = series["labels"]
            for value_name, value in series["values"].items():
                if value_name.startswith("bucket:"):
                    name = family + "_bucket"
                    le = value_name.split(":", 1)[1]
                    key_labels = dict(labels, le=le)
                else:
                    name = value_name
                    key_labels = labels
                key = name + "|" + json.dumps(key_labels, sort_keys=True)
                flat[key] = value
    return flat


def check_histogram_invariants(parsed, failures):
    for family, entry in parsed.items():
        if entry["type"] != "histogram":
            continue
        for series in entry["series"]:
            values = series["values"]
            buckets = sorted(
                (float(le.split(":", 1)[1]) if le.split(":", 1)[1] != "+Inf"
                 else float("inf"), v)
                for le, v in values.items() if le.startswith("bucket:")
            )
            running = -1.0
            for boundary, value in buckets:
                if value < running - 1e-9:
                    failures.append(
                        f"{family} buckets decrease at le={boundary}: "
                        f"{value} < {running}"
                    )
                running = value
            count_value = values.get(family + "_count")
            inf_value = values.get("bucket:+Inf")
            if count_value is not None and inf_value is not None:
                if abs(count_value - inf_value) > 1e-9:
                    failures.append(
                        f"{family} _count {count_value} != +Inf bucket {inf_value}"
                    )


def main(argv=None):
    parser = argparse.ArgumentParser(description="Scrape client")
    parser.add_argument("--url", required=True)
    parser.add_argument("--interval", type=float, default=0.5)
    parser.add_argument("--duration", type=float, default=30.0)
    parser.add_argument("--trail", required=True)
    args = parser.parse_args(argv)

    previous = {}
    failures = []
    stop_requested = {"value": False}

    def _handle_term(signum, frame):
        stop_requested["value"] = True

    signal.signal(signal.SIGTERM, _handle_term)
    signal.signal(signal.SIGINT, _handle_term)

    deadline = time.time() + args.duration
    scrape_count = 0
    os.makedirs(os.path.dirname(os.path.abspath(args.trail)), exist_ok=True)
    with open(args.trail, "w") as trail:
        while time.time() < deadline and not stop_requested["value"]:
            text = fetch_metrics(args.url)
            parsed = parse_metrics(text)
            flat = flatten_series(parsed)
            check_histogram_invariants(parsed, failures)
            for key, value in flat.items():
                old = previous.get(key)
                if old is not None and value < old - 1e-9:
                    # Gauges may legitimately decrease; only cumulative
                    # families are checked here.
                    family = key.split("|", 1)[0]
                    if family.endswith("_total") or family.endswith("_count") \
                            or family.endswith("_sum") or family.endswith("_bucket"):
                        failures.append(
                            f"cumulative series moved backwards: {key} "
                            f"{old} -> {value}"
                        )
            previous = flat
            trail.write(json.dumps(
                {"t": time.time(), "scrape": scrape_count, "metrics": flat},
                sort_keys=True,
            ) + "\n")
            trail.flush()
            scrape_count += 1
            # Poll the shutdown flag instead of one long sleep.
            slept = 0.0
            while slept < args.interval and not stop_requested["value"]:
                time.sleep(min(0.05, args.interval - slept))
                slept += 0.05

    print(f"performed {scrape_count} scrapes, {len(failures)} failures",
          flush=True)
    for failure in failures:
        print("FAIL:", failure, flush=True)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
