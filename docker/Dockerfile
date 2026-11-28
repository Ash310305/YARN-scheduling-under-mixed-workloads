FROM apache/hadoop:3.3.6

USER root

# Install Python 3 and basic utilities for Hadoop Streaming and metrics/health checks
RUN if command -v apt-get >/dev/null 2>&1; then \
        apt-get update && apt-get install -y --no-install-recommends python3 curl procps && rm -rf /var/lib/apt/lists/*; \
    elif command -v yum >/dev/null 2>&1; then \
        yum install -y python3 curl procps-ng && yum clean all; \
    fi

# Ensure `python` resolves to `python3` for streaming jobs
RUN ln -sf /usr/bin/python3 /usr/bin/python

USER hadoop
WORKDIR /opt/hadoop