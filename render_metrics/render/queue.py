"""Small crash-safe file queue used to hand render jobs to the workers.

All paths live on one shared volume, so atomic ``os.rename`` is sufficient for
claiming jobs exactly once::

    queue/<job-id>.json        pending jobs
    processing/<job-id>.json   claimed by exactly one worker
    done/<job-id>.json         finished successfully
    failed/<job-id>.json       finished with an error

A job targets one generation ("gen-a", "gen-b", ...); a worker only claims
jobs for its own generation.  This lets each batch process render jobs of a
different known duration.
"""

import json
import os
import time
import uuid

QUEUE_DIRNAME = "queue"
PROCESSING_DIRNAME = "processing"
DONE_DIRNAME = "done"
FAILED_DIRNAME = "failed"


def _ensure_dirs(queue_root):
    for name in (QUEUE_DIRNAME, PROCESSING_DIRNAME, DONE_DIRNAME, FAILED_DIRNAME):
        os.makedirs(os.path.join(queue_root, name), exist_ok=True)


def submit_job(queue_root, generation, duration, job_id=None):
    """Publish a pending job. Returns its id."""
    _ensure_dirs(queue_root)
    job_id = job_id or uuid.uuid4().hex
    payload = {
        "id": job_id,
        "generation": generation,
        "duration": float(duration),
        "submitted_at": time.time(),
    }
    pending = os.path.join(queue_root, QUEUE_DIRNAME, f"{job_id}.json")
    tmp = pending + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(payload, fh)
    os.replace(tmp, pending)
    return job_id


def claim_job(queue_root, generation):
    """Atomically claim one pending job for this generation.

    Returns ``(job_payload, claimed_path)`` or ``(None, None)`` when no job is
    available.  The atomic rename guarantees that even if two workers scan the
    same queue, exactly one of them wins each job.
    """
    queue_dir = os.path.join(queue_root, QUEUE_DIRNAME)
    processing_dir = os.path.join(queue_root, PROCESSING_DIRNAME)
    os.makedirs(processing_dir, exist_ok=True)
    try:
        names = sorted(os.listdir(queue_dir))
    except FileNotFoundError:
        return None, None
    for name in names:
        if not name.endswith(".json"):
            continue
        pending = os.path.join(queue_dir, name)
        try:
            with open(pending) as fh:
                job = json.load(fh)
        except FileNotFoundError:
            continue
        if job.get("generation") != generation:
            continue
        claimed = os.path.join(processing_dir, name)
        try:
            os.rename(pending, claimed)
        except FileNotFoundError:
            # Another worker claimed it first.
            continue
        job["claimed_path"] = claimed
        return job, claimed
    return None, None


def release_job(queue_root, job, redirect_generation=None):
    """Return a claimed, not-completed job to the pending queue.

    Used when a worker is shut down mid-render.  The atomic rename means the
    job becomes claimable again exactly once, so it will be counted when it
    actually completes instead of being lost or double-counted.

    ``redirect_generation`` retargets the job at another generation: when an
    old batch is being rolled, the released job is handed to the new batch
    rather than waiting forever for a generation that is going away.
    """
    queue_dir = os.path.join(queue_root, QUEUE_DIRNAME)
    os.makedirs(queue_dir, exist_ok=True)
    claimed = job["claimed_path"]
    pending = os.path.join(queue_dir, os.path.basename(claimed))
    if redirect_generation is not None and redirect_generation != job.get(
        "generation"
    ):
        original_generation = job.get("generation")
        job["generation"] = redirect_generation
        job["requeued_from"] = original_generation
        tmp = pending + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(job, fh)
        os.replace(tmp, pending)
        try:
            os.remove(claimed)
        except FileNotFoundError:
            pass
        return pending
    try:
        os.rename(claimed, pending)
    except FileNotFoundError:
        # Already released/finished by another path; nothing to do.
        pass
    return pending


def finish_job(queue_root, job, status, observed_duration):
    """Move a claimed job into done/ or failed/ with a result record."""
    claimed = job["claimed_path"]
    target_dir = os.path.join(
        queue_root, DONE_DIRNAME if status == "success" else FAILED_DIRNAME
    )
    os.makedirs(target_dir, exist_ok=True)
    result = dict(job)
    result.pop("claimed_path", None)
    result["status"] = status
    result["observed_duration"] = observed_duration
    result["finished_at"] = time.time()
    target = os.path.join(target_dir, f"{job['id']}.json")
    tmp = target + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(result, fh)
    os.replace(tmp, target)
    os.remove(claimed)
    return target


def wait_for_results(queue_root, job_ids, timeout, poll_interval=0.1):
    """Block until all ids appear in done/ or failed/; raise on timeout."""
    deadline = time.time() + timeout
    remaining = set(job_ids)
    while remaining and time.time() < deadline:
        for job_id in list(remaining):
            if os.path.exists(
                os.path.join(queue_root, DONE_DIRNAME, f"{job_id}.json")
            ) or os.path.exists(
                os.path.join(queue_root, FAILED_DIRNAME, f"{job_id}.json")
            ):
                remaining.discard(job_id)
        if remaining:
            time.sleep(poll_interval)
    if remaining:
        raise TimeoutError(f"jobs never finished: {sorted(remaining)}")


def result_status(queue_root, job_id):
    for dirname in (DONE_DIRNAME, FAILED_DIRNAME):
        path = os.path.join(queue_root, dirname, f"{job_id}.json")
        if os.path.exists(path):
            with open(path) as fh:
                return json.load(fh)["status"]
    return None
