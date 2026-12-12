"""Render service container.

One process per container spawns ``--workers`` worker processes.  All workers
of one container share the container's *own* multiprocess metrics directory
(``$METRICS_ROOT/$GENERATION/$INSTANCE_ID``) and are distinguished inside it by
their local PID, exactly as prometheus_client multiprocess mode expects.

Two containers may safely reuse the same local PID because their
PROMETHEUS_MULTIPROC_DIR values are different directories.

Graceful shutdown:
  1. SIGTERM -> stop handing out new jobs
  2. workers finish the render they hold (slots go back to 0)
  3. the container writes the ``sealed`` marker, which tells the aggregator on
     its very next scrape that every slot of this instance is gone
  4. the process exits.  An operator (reaper/roller) may then remove the
     instance directory; the aggregator has already frozen the final counter
     and histogram contribution in its persistent state.
"""

import argparse
import multiprocessing as mp
import os
import signal
import sys
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from bootstrap import apply_bootstrap_paths  # noqa: E402

apply_bootstrap_paths()

# NOTE: project imports are deliberately kept out of module scope.  Under the
# multiprocessing "spawn" start method a child re-executes this file top to
# bottom *before* multiprocessing's prepare() restores the parent's sys.path;
# apply_bootstrap_paths() above re-installs the needed paths from the
# RENDER_PYTHONPATH env var before any project import happens.


def _worker_loop(worker_id, inst_dir, queue_root, generation, shutdown_event):
    """Worker process: claim -> render -> observe, until shutdown."""
    # Imports inside the worker body: by the time the function runs, the spawn
    # preparation has restored the parent process's sys.path.
    from render import queue as jobqueue
    from render.metrics_def import build_instruments

    # Standard multiprocess mode: every process gets one mmap file per metric,
    # keyed by its own PID inside this container's directory.
    os.environ["PROMETHEUS_MULTIPROC_DIR"] = inst_dir
    # Keep emitted series limited to the fixed metric families.
    os.environ.setdefault("PROMETHEUS_DISABLE_CREATED_SERIES", "true")

    jobs_total, duration, slot_active = build_instruments()
    slot = slot_active.labels(slot=str(worker_id))
    slot.set(0.0)

    while not shutdown_event.is_set():
        job, claimed = jobqueue.claim_job(queue_root, generation)
        if job is None:
            # Poll rather than blocking on the event: on this platform a
            # SIGTERM that interrupts Event.wait() can prevent the handler's
            # set() from becoming visible to this child process.
            for _ in range(10):
                if shutdown_event.is_set():
                    break
                time.sleep(0.01)
            continue
        slot.set(1.0)
        started = time.monotonic()
        interrupted = False
        try:
            # The "render": a sleep of a known duration.
            remaining = max(0.0, job["duration"])
            while remaining > 0.0 and not shutdown_event.is_set():
                step = min(0.05, remaining)
                time.sleep(step)
                remaining -= step
            observed = time.monotonic() - started
            if shutdown_event.is_set() and remaining > 0.0:
                # Shutdown interrupted the render before it finished. Do not
                # count it as a successful render: release the claim so the
                # takeover generation can pick the job up and account for it
                # once.  RENDER_TAKEOVER_GENERATION names that generation;
                # when unset the job stays targeted at its original one.
                interrupted = True
                takeover = os.environ.get("RENDER_TAKEOVER_GENERATION")
                jobqueue.release_job(
                    queue_root, job, redirect_generation=takeover
                )
            else:
                # Counter and histogram are updated together, once, and only
                # for work that actually completed.
                jobs_total.labels(status="success").inc()
                duration.labels(status="success").observe(observed)
                jobqueue.finish_job(queue_root, job, "success", observed)
        except Exception as exc:  # pragma: no cover - defensive
            observed = time.monotonic() - started
            jobs_total.labels(status="failure").inc()
            duration.labels(status="failure").observe(observed)
            job["error"] = repr(exc)
            jobqueue.finish_job(queue_root, job, "failure", observed)
        finally:
            # Idle again before the next claim, so a scrape during a gap never
            # reports this slot as busy.
            slot.set(0.0)


def main(argv=None):
    from render import common, queue as jobqueue  # local: see note above

    parser = argparse.ArgumentParser(description="Render service instance")
    parser.add_argument("--metrics-root", required=True)
    parser.add_argument("--queue-root", required=True)
    parser.add_argument("--generation", required=True)
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument(
        "--instance-id",
        default=None,
        help="defaults to a fresh UUID; fixed in tests for reproducibility",
    )
    parser.add_argument(
        "--heartbeat-interval",
        type=float,
        default=common.DEFAULT_HEARTBEAT_INTERVAL,
    )
    parser.add_argument(
        "--shutdown-timeout",
        type=float,
        default=30.0,
        help="maximum seconds to wait for in-flight renders on SIGTERM",
    )
    parser.add_argument(
        "--run-for",
        type=float,
        default=None,
        help="optional self-shutdown after this many seconds (used by "
        "one-off acceptance containers); normal containers leave this unset",
    )
    args = parser.parse_args(argv)

    instance_id = args.instance_id or uuid.uuid4().hex
    inst_dir = os.path.join(args.metrics_root, args.generation, instance_id)
    os.makedirs(inst_dir, exist_ok=True)
    with open(common.instance_info_path(inst_dir), "w") as fh:
        import json

        json.dump(
            {
                "generation": args.generation,
                "instance_id": instance_id,
                "workers": args.workers,
                "started_at": time.time(),
                "pid": os.getpid(),
            },
            fh,
        )
    common.write_heartbeat(inst_dir)

    ctx = mp.get_context("spawn")
    shutdown_event = ctx.Event()
    workers = []
    for worker_id in range(args.workers):
        p = ctx.Process(
            target=_worker_loop,
            args=(
                worker_id,
                inst_dir,
                args.queue_root,
                args.generation,
                shutdown_event,
            ),
            name=f"render-worker-{worker_id}",
        )
        p.start()
        workers.append(p)

    def _handle_term(signum, frame):
        shutdown_event.set()

    signal.signal(signal.SIGTERM, _handle_term)
    signal.signal(signal.SIGINT, _handle_term)

    # Heartbeat loop: keep the instance visibly alive while the container
    # runs.  Polling sleep instead of Event.wait() for the signal-delivery
    # reason documented in the worker loop.
    self_stop_deadline = (
        time.time() + args.run_for if args.run_for is not None else None
    )
    while not shutdown_event.is_set():
        common.write_heartbeat(inst_dir)
        for _ in range(max(1, int(args.heartbeat_interval / 0.05))):
            if shutdown_event.is_set():
                break
            if (
                self_stop_deadline is not None
                and time.time() >= self_stop_deadline
            ):
                # Time-bounded run (acceptance one-off container): take the
                # same graceful-shutdown path as a SIGTERM.
                shutdown_event.set()
                break
            time.sleep(0.05)

    # Graceful shutdown: wait for in-flight renders, then seal.
    deadline = time.time() + args.shutdown_timeout
    for p in workers:
        remaining = max(0.0, deadline - time.time())
        p.join(timeout=remaining)
    for p in workers:
        if p.is_alive():  # pragma: no cover - only on shutdown-timeout path
            p.terminate()
            p.join(timeout=5)

    common.write_sealed(inst_dir, args.generation, instance_id)
    # One last heartbeat-free touch is unnecessary: sealing alone marks death.
    return 0


if __name__ == "__main__":
    sys.exit(main())
