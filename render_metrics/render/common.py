"""On-disk conventions shared by service containers, the aggregator and tests.

Layout under the shared volume (METRICS_ROOT)::

    metrics/
      gen-a/
        <instance-uuid>/
          prometheus .db files (standard multiprocess naming: type_mode_pid.db)
          heartbeat            mtime refreshed while the instance is alive
          sealed               created during graceful shutdown
      gen-b/
        ...
      _aggregator_state/
        instances/             one JSON file per instance ever observed

A container's multiprocess directory therefore never contains another
container's files, even when two containers reuse the same local PID.
"""

import json
import os
import time

HEARTBEAT_FILENAME = "heartbeat"
SEALED_FILENAME = "sealed"
INSTANCE_INFO_FILENAME = "instance.json"
STATE_DIRNAME = "_aggregator_state"
INSTANCES_STATE_DIRNAME = "instances"

# Heartbeat cadence and staleness threshold.  Overridable for fast tests.
DEFAULT_HEARTBEAT_INTERVAL = 0.5
DEFAULT_STALE_AFTER = 2.5


def list_generation_dirs(metrics_root):
    """Return absolute paths of generation directories under metrics_root.

    The aggregator's own state directory is explicitly excluded.
    """
    if not os.path.isdir(metrics_root):
        return []
    result = []
    for name in sorted(os.listdir(metrics_root)):
        path = os.path.join(metrics_root, name)
        if name == STATE_DIRNAME or not os.path.isdir(path):
            continue
        result.append(path)
    return result


def list_instance_dirs(metrics_root):
    """Yield (generation, instance_id, absolute_path) for every instance dir."""
    for gen_dir in list_generation_dirs(metrics_root):
        generation = os.path.basename(gen_dir)
        if not os.path.isdir(gen_dir):
            continue
        for instance_id in sorted(os.listdir(gen_dir)):
            inst_dir = os.path.join(gen_dir, instance_id)
            if os.path.isdir(inst_dir):
                yield generation, instance_id, inst_dir


def heartbeat_path(inst_dir):
    return os.path.join(inst_dir, HEARTBEAT_FILENAME)


def sealed_path(inst_dir):
    return os.path.join(inst_dir, SEALED_FILENAME)


def instance_info_path(inst_dir):
    return os.path.join(inst_dir, INSTANCE_INFO_FILENAME)


def write_heartbeat(inst_dir):
    path = heartbeat_path(inst_dir)
    with open(path, "w") as fh:
        fh.write(f"{time.time():.6f}\n")


def write_sealed(inst_dir, generation, instance_id):
    """Atomically publish the graceful-shutdown marker."""
    path = sealed_path(inst_dir)
    tmp = path + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(
            {
                "generation": generation,
                "instance_id": instance_id,
                "sealed_at": time.time(),
            },
            fh,
        )
    os.replace(tmp, path)


def is_sealed(inst_dir):
    return os.path.exists(sealed_path(inst_dir))


def heartbeat_age(inst_dir):
    try:
        return time.time() - os.stat(heartbeat_path(inst_dir)).st_mtime
    except FileNotFoundError:
        return float("inf")


def is_instance_live(inst_dir, stale_after_seconds):
    """A sealed instance is never live; otherwise require a fresh heartbeat."""
    if is_sealed(inst_dir):
        return False
    return heartbeat_age(inst_dir) <= stale_after_seconds


def state_dir(metrics_root):
    return os.path.join(metrics_root, STATE_DIRNAME)


def instance_state_path(metrics_root, generation, instance_id):
    return os.path.join(
        state_dir(metrics_root),
        INSTANCES_STATE_DIRNAME,
        f"{generation}__{instance_id}.json",
    )


def atomic_write_json(path, payload):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w") as fh:
        json.dump(payload, fh, sort_keys=True, indent=2)
    os.replace(tmp, path)


def read_json(path):
    with open(path) as fh:
        return json.load(fh)
