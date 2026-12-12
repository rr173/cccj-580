#!/usr/bin/env python3
"""Isolated-mode bootstrap.

``python -I`` ignores PYTHONPATH, but the render service must run isolated
(no implicit cwd/sys.path lookups) while still importing two location-specific
trees: the prometheus_client checkout and this project.

The bootstrap resolves both as absolute paths, exports them through the
``RENDER_PYTHONPATH`` environment variable (ordinary env vars survive
``os.execv`` and the multiprocessing "spawn" of workers) and re-executes the
real entrypoint as a genuine ``__main__`` process.  Every entrypoint calls
:func:`apply_bootstrap_paths` at its very top to install those paths.

Usage:
    python3 -I bootstrap.py <entrypoint-script> [args...]

The locations are taken from, in order of precedence:
  * PROMETHEUS_CLIENT_PATH / RENDER_METRICS_PATH environment variables
  * /opt/prometheus_client and /opt/render_metrics (container layout)
  * directories relative to this file (local source tree)
"""

import os
import sys

PATH_ENV = "RENDER_PYTHONPATH"


def apply_bootstrap_paths():
    """Install bootstrap-provided import paths. Safe to call repeatedly."""
    raw = os.environ.get(PATH_ENV)
    if not raw:
        return
    for path in reversed(raw.split(os.pathsep)):
        if path and path not in sys.path:
            sys.path.insert(0, path)


def _candidate(env_var, container_path, local_path):
    value = os.environ.get(env_var)
    if value and os.path.isdir(value):
        return value
    if os.path.isdir(container_path):
        return container_path
    if os.path.isdir(local_path):
        return local_path
    raise SystemExit(
        f"bootstrap: cannot locate {env_var or container_path} "
        f"(tried env, {container_path}, {local_path})"
    )


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    project_root = here
    workspace = os.path.dirname(project_root)

    # Local source layout: /workspace/prometheus_client is the package itself,
    # so its parent (/workspace) belongs on sys.path. Container layout uses
    # /opt/prometheus_client containing the package directory.
    prometheus_path = _candidate(
        "PROMETHEUS_CLIENT_PATH",
        "/opt/prometheus_client",
        workspace,
    )
    metrics_path = _candidate(
        "RENDER_METRICS_PATH",
        "/opt/render_metrics",
        project_root,
    )

    # Preserve anything a caller already exported, then hand the paths to the
    # re-executed process through the environment (survives execv + spawn).
    existing = [p for p in os.environ.get(PATH_ENV, "").split(os.pathsep) if p]
    paths = []
    for path in [prometheus_path, metrics_path] + existing:
        if path not in paths:
            paths.append(path)
    os.environ[PATH_ENV] = os.pathsep.join(paths)

    if len(sys.argv) < 2:
        raise SystemExit("usage: bootstrap.py <entrypoint> [args...]")
    entrypoint = sys.argv[1]
    if not os.path.isabs(entrypoint):
        candidate = os.path.join(metrics_path, entrypoint)
        if os.path.exists(candidate):
            entrypoint = candidate

    # Re-exec as a real __main__ process.  Running the entrypoint through
    # exec() instead would leave a synthetic __main__ module, which breaks
    # multiprocessing "spawn" (the child cannot re-import worker functions
    # from __main__).
    os.execv(sys.executable, [sys.executable, "-I", entrypoint] + sys.argv[2:])


if __name__ == "__main__":
    main()
