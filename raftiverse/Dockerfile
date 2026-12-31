FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends python3 ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/raftiverse
COPY raft-node /usr/local/bin/raft-node
COPY switch.py start.sh ./
RUN chmod +x /usr/local/bin/raft-node /opt/raftiverse/start.sh
ENTRYPOINT ["/bin/sh", "/opt/raftiverse/start.sh"]
