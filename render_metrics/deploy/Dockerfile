# Single image for every role (service instance, aggregator, clients).
# The role is selected by the entrypoint arguments, so all four acceptance
# containers run identical code with identical metric definitions.
FROM python:3.11-slim

# Isolated, deterministic Python behavior for every role.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PROMETHEUS_DISABLE_CREATED_SERIES=true

# The prometheus_client library and the render project live side by side.
# Build context is expected to provide:
#   ./prometheus_client/   (the library checkout)
#   ./render_metrics/      (this project)
COPY prometheus_client /opt/prometheus_client
COPY render_metrics /opt/render_metrics

# Shared volume mount point (metrics tree + durable job queue).
RUN mkdir -p /srv/shared
WORKDIR /opt/render_metrics

# Every container enters through the isolated-mode bootstrap.
ENTRYPOINT ["python3", "-I", "/opt/render_metrics/bootstrap.py"]
