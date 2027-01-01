# Throwaway image for the unprivileged handoff integration test.
# Build from the repository root: docker build -f tests/integration/Dockerfile -t rawseal-handoff-test .
FROM debian:bookworm-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends python3 python3-venv \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY pyproject.toml README.md LICENSE /src/
COPY rawseal /src/rawseal
COPY examples /src/examples

RUN python3 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir .

COPY tests/integration/unprivileged_handoff.sh /usr/local/bin/unprivileged_handoff.sh
RUN chmod 0755 /usr/local/bin/unprivileged_handoff.sh

CMD ["/usr/local/bin/unprivileged_handoff.sh"]
