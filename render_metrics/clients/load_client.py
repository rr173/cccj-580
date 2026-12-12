"""Render-job load generator.

Runs in its own container. Submits jobs for a given generation at a steady
rate until the target count is reached (or forever in --loop mode). Every
submission is durable via the shared-volume queue, so no request is lost while
generations overlap.
"""

import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from bootstrap import apply_bootstrap_paths  # noqa: E402

apply_bootstrap_paths()

from render import queue as jobqueue  # noqa: E402


def main(argv=None):
    parser = argparse.ArgumentParser(description="Render job submitter")
    parser.add_argument("--queue-root", required=True)
    parser.add_argument("--generation", required=True)
    parser.add_argument("--count", type=int, default=10)
    parser.add_argument("--duration", type=float, required=True,
                        help="known render duration in seconds")
    parser.add_argument("--interval", type=float, default=1.0)
    parser.add_argument("--loop", action="store_true",
                        help="keep submitting until killed")
    args = parser.parse_args(argv)

    submitted = []
    i = 0
    while args.loop or i < args.count:
        job_id = jobqueue.submit_job(
            args.queue_root,
            args.generation,
            args.duration,
            job_id=f"{args.generation}-job-{i:04d}-{os.getpid()}",
        )
        submitted.append(job_id)
        i += 1
        print(f"submitted {job_id} (duration={args.duration}s)", flush=True)
        if not args.loop and i >= args.count:
            break
        time.sleep(args.interval)

    print(f"submitted {len(submitted)} jobs for {args.generation}", flush=True)
    if not args.loop:
        jobqueue.wait_for_results(args.queue_root, submitted, timeout=120)
        statuses = {}
        for job_id in submitted:
            status = jobqueue.result_status(args.queue_root, job_id)
            statuses[status] = statuses.get(status, 0) + 1
        print(f"all jobs finished: {statuses}", flush=True)
        if set(statuses) - {"success"}:
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
