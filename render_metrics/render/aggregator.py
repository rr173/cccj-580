"""Generation-aware metrics aggregator (the scrape endpoint).

Why a custom collector is needed
--------------------------------
The stock ``MultiProcessCollector`` globs ``*.db`` in *one* directory and
keeps nothing between scrapes.  It therefore loses every cumulative value as
soon as an old generation's directory is removed, and it cannot tell a dead
worker's gauge file from a live one across containers that may reuse PIDs.

This collector instead:

* scans ``<metrics-root>/<generation>/<instance>/`` directories, one per
  container (local PIDs only have to be unique *inside* one directory);
* merges each directory with the stock, well-tested multiprocess merge logic;
* keeps a persistent, per-instance cumulative state in
  ``<metrics-root>/_aggregator_state/`` so the final Counter/Histogram
  contribution of a dead instance survives the removal of its directory;
* only sums the active-slot gauge of instances that are currently alive
  (fresh heartbeat and no ``sealed`` marker), so a confirmed-exited instance
  disappears from the very next successful scrape regardless of how many
  cumulative counters it left behind.

Monotonicity / no-double-counting invariants
--------------------------------------------
* Each container has a unique ``(generation, instance_id)`` and its own
  directory, so one render can only ever be recorded in one instance state.
* Per instance, cumulative series are stored as the running maximum of the
  merged mmap values: a scrape can never move a value backwards.
* Exposed totals are the sum of the per-instance cumulative values, so each
  completed render is added exactly once, across generations and across
  changes of which directories are monitored.
"""

import argparse
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from bootstrap import apply_bootstrap_paths  # noqa: E402

apply_bootstrap_paths()

from prometheus_client import CollectorRegistry, start_http_server  # noqa: E402
from prometheus_client.metrics_core import Metric  # noqa: E402
from prometheus_client.multiprocess import MultiProcessCollector  # noqa: E402
from prometheus_client.utils import floatToGoString  # noqa: E402

from render import common  # noqa: E402
from render.metrics_def import (  # noqa: E402
    COUNTER_HELP,
    COUNTER_NAME,
    DURATION_BUCKETS,
    HISTOGRAM_HELP,
    HISTOGRAM_NAME,
    SLOT_GAUGE_HELP,
    SLOT_GAUGE_NAME,
)


def _labels_key(labels):
    """Stable JSON key for a label dict."""
    return json.dumps(labels, sort_keys=True)


def _new_instance_state(generation, instance_id):
    return {
        "generation": generation,
        "instance_id": instance_id,
        "first_seen": time.time(),
        "last_seen": None,
        "sealed": False,
        "directory_removed": False,
        "final": False,
        # family -> labels_key -> value
        "counters": {},
        # family -> {"bucket": {labels_key: {le: value}},
        #            "sum": {labels_key: value},
        #            "count": {labels_key: value}}
        "histograms": {},
    }


class GenerationAggregator:
    def __init__(self, metrics_root, stale_after_seconds=common.DEFAULT_STALE_AFTER):
        self._root = metrics_root
        self._stale_after = stale_after_seconds
        self._state = {}
        self._load_state()

    # ------------------------------------------------------------------ state
    def _load_state(self):
        state_dir = os.path.join(
            common.state_dir(self._root), common.INSTANCES_STATE_DIRNAME
        )
        if not os.path.isdir(state_dir):
            return
        for name in sorted(os.listdir(state_dir)):
            if not name.endswith(".json"):
                continue
            try:
                payload = common.read_json(os.path.join(state_dir, name))
            except (FileNotFoundError, json.JSONDecodeError):
                continue
            key = (payload["generation"], payload["instance_id"])
            self._state[key] = payload

    def _save_state(self, payload):
        common.atomic_write_json(
            common.instance_state_path(
                self._root, payload["generation"], payload["instance_id"]
            ),
            payload,
        )

    # ------------------------------------------------------------- per-instance
    @staticmethod
    def _merge_instance_dir(inst_dir):
        """Run the stock multiprocess merge over one container's files.

        Raises FileNotFoundError if the directory disappears mid-scrape; the
        caller treats that as "no new data" and keeps the frozen state.
        """
        try:
            names = os.listdir(inst_dir)
        except FileNotFoundError:
            raise
        files = sorted(
            os.path.join(inst_dir, name)
            for name in names
            if name.endswith(".db")
        )
        if not files:
            return {}
        families = {}
        for metric in MultiProcessCollector.merge(files, accumulate=True):
            families[metric.name] = metric
        return families

    @staticmethod
    def _extract(families):
        """Turn merged Metric objects into plain, JSON-serialisable totals."""
        counters = {}
        histograms = {}
        gauges = {}
        for name, metric in families.items():
            if metric.type == "counter":
                for sample in metric.samples:
                    # The merged family carries the base name (render_jobs);
                    # the cumulative sample is render_jobs_total. Ignore any
                    # auxiliary *_created sample.
                    if not sample.name.endswith("_total"):
                        continue
                    series = counters.setdefault(sample.name, {})
                    series[_labels_key(sample.labels)] = sample.value
            elif metric.type == "histogram":
                hist = histograms.setdefault(
                    name, {"bucket": {}, "sum": {}, "count": {}}
                )
                for sample in metric.samples:
                    if sample.name.endswith("_bucket"):
                        le = str(sample.labels["le"])
                        labels_no_le = {
                            k: v for k, v in sample.labels.items() if k != "le"
                        }
                        hist["bucket"].setdefault(_labels_key(labels_no_le), {})[
                            le
                        ] = sample.value
                    elif sample.name.endswith("_sum"):
                        hist["sum"][_labels_key(sample.labels)] = sample.value
                    elif sample.name.endswith("_count"):
                        hist["count"][_labels_key(sample.labels)] = sample.value
            elif metric.type == "gauge":
                # livesum merge already stripped the pid label and summed the
                # worker processes of this instance.
                for sample in metric.samples:
                    if sample.name != name:
                        continue
                    key = _labels_key(sample.labels)
                    gauges[key] = gauges.get(key, 0.0) + sample.value
        return counters, histograms, gauges

    @staticmethod
    def _merge_max_dict(target, incoming):
        """Monotonic per-key maximum merge of scalar label series."""
        for key, value in incoming.items():
            if value > target.get(key, float("-inf")):
                target[key] = value

    def _absorb(self, payload, counters, histograms):
        """Fold one scrape of one instance into its persistent state."""
        for family, series in counters.items():
            self._merge_max_dict(payload["counters"].setdefault(family, {}), series)
        for family, incoming in histograms.items():
            stored = payload["histograms"].setdefault(
                family, {"bucket": {}, "sum": {}, "count": {}}
            )
            for label_key, by_le in incoming["bucket"].items():
                target = stored["bucket"].setdefault(label_key, {})
                # Cumulative buckets: every boundary must be non-decreasing.
                for le, value in by_le.items():
                    if value > target.get(le, float("-inf")):
                        target[le] = value
            self._merge_max_dict(stored["sum"], incoming["sum"])
            self._merge_max_dict(stored["count"], incoming["count"])

    # ------------------------------------------------------------------ scrape
    def refresh(self):
        """Scan the volume, update persistent state, return a scrape summary."""
        discovered = {}
        for generation, instance_id, inst_dir in common.list_instance_dirs(
            self._root
        ):
            discovered[(generation, instance_id)] = inst_dir

        live_gauges = {}
        for key, inst_dir in discovered.items():
            payload = self._state.get(key)
            if payload is None:
                payload = _new_instance_state(*key)
                self._state[key] = payload
            payload["last_seen"] = time.time()
            payload["sealed"] = common.is_sealed(inst_dir)

            try:
                families = self._merge_instance_dir(inst_dir)
            except FileNotFoundError:
                # Directory removed mid-scrape: keep the previous frozen
                # values and finalise on a later pass once it is fully gone.
                families = {}
            counters, histograms, gauges = self._extract(families)

            # Cumulative state absorbs every observed value, live or not:
            # even a sealed-but-not-yet-deleted directory contributes.
            if not payload["final"]:
                self._absorb(payload, counters, histograms)

            is_live = common.is_instance_live(inst_dir, self._stale_after)
            if is_live:
                for label_key, value in gauges.items():
                    live_gauges[label_key] = live_gauges.get(label_key, 0.0) + value
            elif not payload["final"] and payload["sealed"]:
                # Graceful shutdown confirmed: freeze immediately. The
                # directory may be deleted at any time afterwards.
                payload["final"] = True
            self._save_state(payload)

        # Instances whose directory has been removed: keep their frozen
        # cumulative contribution forever, mark them gone.
        for key, payload in self._state.items():
            if key not in discovered and not payload["directory_removed"]:
                payload["directory_removed"] = True
                payload["final"] = True
                payload["last_seen"] = time.time()
                self._save_state(payload)

        return live_gauges

    # ----------------------------------------------------------- exposition
    def _build_metrics(self, live_gauges):
        # Counter families carry the base name in the TYPE line while the
        # cumulative sample keeps the conventional _total suffix, exactly like
        # the stock Counter('render_jobs_total', ...) exposition.
        counter_base = (
            COUNTER_NAME[: -len("_total")]
            if COUNTER_NAME.endswith("_total")
            else COUNTER_NAME
        )
        counter_metric = Metric(counter_base, COUNTER_HELP, "counter")
        histogram_metric = Metric(HISTOGRAM_NAME, HISTOGRAM_HELP, "histogram")
        gauge_metric = Metric(SLOT_GAUGE_NAME, SLOT_GAUGE_HELP, "gauge")

        counter_totals = {}
        hist_totals = {}
        for payload in self._state.values():
            for family, series in payload["counters"].items():
                if family != COUNTER_NAME:
                    continue
                for label_key, value in series.items():
                    counter_totals[label_key] = (
                        counter_totals.get(label_key, 0.0) + value
                    )
            hist = payload["histograms"].get(HISTOGRAM_NAME)
            if hist is None:
                continue
            bucket_totals = hist_totals.setdefault("bucket", {})
            sum_totals = hist_totals.setdefault("sum", {})
            count_totals = hist_totals.setdefault("count", {})
            for label_key, by_le in hist["bucket"].items():
                dest = bucket_totals.setdefault(label_key, {})
                for le, value in by_le.items():
                    dest[le] = dest.get(le, 0.0) + value
            for label_key, value in hist["sum"].items():
                sum_totals[label_key] = sum_totals.get(label_key, 0.0) + value
            for label_key, value in hist["count"].items():
                count_totals[label_key] = count_totals.get(label_key, 0.0) + value

        for label_key, value in sorted(counter_totals.items()):
            counter_metric.add_sample(
                COUNTER_NAME, json.loads(label_key), float(value)
            )

        canonical_le = [floatToGoString(b) for b in DURATION_BUCKETS] + ["+Inf"]
        all_label_keys = set(hist_totals.get("count", {})) | set(
            hist_totals.get("sum", {})
        ) | set(hist_totals.get("bucket", {}))
        for label_key in sorted(all_label_keys):
            labels = json.loads(label_key)
            by_le = hist_totals.get("bucket", {}).get(label_key, {})
            for le in canonical_le:
                histogram_metric.add_sample(
                    HISTOGRAM_NAME + "_bucket",
                    dict(labels, le=le),
                    float(by_le.get(le, 0.0)),
                )
            histogram_metric.add_sample(
                HISTOGRAM_NAME + "_sum",
                dict(labels),
                float(hist_totals.get("sum", {}).get(label_key, 0.0)),
            )
            histogram_metric.add_sample(
                HISTOGRAM_NAME + "_count",
                dict(labels),
                float(hist_totals.get("count", {}).get(label_key, 0.0)),
            )

        for label_key, value in sorted(live_gauges.items()):
            gauge_metric.add_sample(
                SLOT_GAUGE_NAME, json.loads(label_key), float(value)
            )
        return [counter_metric, histogram_metric, gauge_metric]

    def collect(self):
        live_gauges = self.refresh()
        return self._build_metrics(live_gauges)


def build_registry(metrics_root, stale_after_seconds):
    registry = CollectorRegistry()
    registry.register(
        GenerationAggregator(
            metrics_root, stale_after_seconds=stale_after_seconds
        )
    )
    return registry


def main(argv=None):
    parser = argparse.ArgumentParser(description="Generation-aware metrics aggregator")
    parser.add_argument("--metrics-root", required=True)
    parser.add_argument("--port", type=int, default=9100)
    parser.add_argument(
        "--stale-after",
        type=float,
        default=common.DEFAULT_STALE_AFTER,
        help="seconds without a heartbeat before an instance is treated as dead",
    )
    args = parser.parse_args(argv)
    registry = build_registry(args.metrics_root, args.stale_after)
    start_http_server(args.port, registry=registry)
    print(
        f"aggregator scraping {args.metrics_root} on :{args.port}",
        flush=True,
    )
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
