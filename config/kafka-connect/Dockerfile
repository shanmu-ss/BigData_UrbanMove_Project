# ─────────────────────────────────────────────────────────────
#  Kafka Connect — multi-stage build
#  Stage 1: debian:12-slim downloads connector JARs
#  Stage 2: apache/kafka:3.7.1 (no package manager — copy only)
# ─────────────────────────────────────────────────────────────

# ── Stage 1: Download connector artifacts ────────────────────
FROM python:3.11-slim AS downloader

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl unzip ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /downloads

# Download JDBC connector from Confluent Hub API (authoritative source)
# This produces a directory named: confluentinc-kafka-connect-jdbc-10.7.4
RUN curl -sSL --fail \
    "https://api.hub.confluent.io/api/plugins/confluentinc/kafka-connect-jdbc/versions/10.7.4/archive" \
    -o jdbc.zip \
    && unzip -q jdbc.zip \
    && rm jdbc.zip

# Add PostgreSQL JDBC driver into the connector lib dir
# Using find so it works regardless of exact directory name
RUN CONNECTOR_DIR=$(find /downloads -maxdepth 1 -mindepth 1 -type d | head -1) \
    && mkdir -p "${CONNECTOR_DIR}/lib" \
    && curl -sSL --fail \
       "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar" \
       -o "${CONNECTOR_DIR}/lib/postgresql-42.7.3.jar"

# ── Stage 2: Final image ──────────────────────────────────────
FROM apache/kafka:3.7.1

USER root

# Create plugin directory and copy downloaded connector
RUN mkdir -p /opt/kafka/plugins
COPY --from=downloader /downloads /opt/kafka/plugins/

# Copy worker config
COPY connect-standalone.properties /opt/kafka/config/connect-distributed.properties

# Fix permissions
RUN chown -R appuser:appuser /opt/kafka/plugins /opt/kafka/config/connect-distributed.properties

USER appuser

CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/kafka/config/connect-distributed.properties"]
