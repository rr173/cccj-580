"""Shared metric definitions for the rendering service.

The same metric names, label names and histogram buckets MUST be used by every
generation of containers.  The acceptance checks pin these values.

Instrumentation uses prometheus_client multiprocess mode: every worker process
of one container writes into that container's own PROMETHEUS_MULTIPROC_DIR,
so local PIDs only need to be unique *inside* one container.  Different
containers (including different generations that may reuse the same host/local
PID) write into different directories and can therefore never clobber each
other.
"""

# Fixed histogram bucket boundaries, identical across both generations.
# Job durations in the acceptance scenario land on the 0.3 / 1.2 boundaries so
# the bucket counts are exactly predictable.
DURATION_BUCKETS = (0.1, 0.3, 0.6, 1.2, 2.5, 5.0)

# Fixed label sets.  These are part of the acceptance contract and must not
# change between generations.
COUNTER_LABELS = ("status",)
HISTOGRAM_LABELS = ("status",)
SLOT_GAUGE_LABELS = ("slot",)

COUNTER_NAME = "render_jobs_total"
HISTOGRAM_NAME = "render_duration_seconds"
SLOT_GAUGE_NAME = "render_slot_active"

COUNTER_HELP = "Number of render jobs processed by result status."
HISTOGRAM_HELP = "Wall-clock duration of processed render jobs in seconds."
SLOT_GAUGE_HELP = "1 while a render slot is busy with a job, 0 when idle."


def build_instruments():
    """Create the multiprocess metric objects.

    Must be called after PROMETHEUS_MULTIPROC_DIR is configured.  Importing
    prometheus_client metrics here (rather than at module import time) keeps
    the aggregator process free of multiprocess-mode configuration.
    """
    from prometheus_client import Counter, Histogram, Gauge

    jobs_total = Counter(
        COUNTER_NAME,
        COUNTER_HELP,
        COUNTER_LABELS,
    )
    duration = Histogram(
        HISTOGRAM_NAME,
        HISTOGRAM_HELP,
        HISTOGRAM_LABELS,
        buckets=DURATION_BUCKETS,
    )
    # livesum: value is the sum across live worker processes; the
    # aggregator additionally restricts "live" to instances with a fresh
    # heartbeat, so confirmed-exited instances disappear from the next scrape.
    slot_active = Gauge(
        SLOT_GAUGE_NAME,
        SLOT_GAUGE_HELP,
        SLOT_GAUGE_LABELS,
        multiprocess_mode="livesum",
    )
    return jobs_total, duration, slot_active
