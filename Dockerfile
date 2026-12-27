FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends python3-psycopg postgresql-15 \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/fission
COPY relay.py guest.py ./
COPY start.sh ./
ENTRYPOINT ["/bin/sh", "/opt/fission/start.sh"]
