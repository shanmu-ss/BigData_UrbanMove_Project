# ─────────────────────────────────────────────────────────────
#  Kafka Connect — multi-stage build
#  Stage 1: downloads connector JARs
#  Stage 2: apache/kafka:3.7.1 final image with entrypoint
# ─────────────────────────────────────────────────────────────

# Stage 1: Download connector artifacts
FROM python:3.11-slim AS downloader

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl unzip ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /downloads

# Download JDBC connector from Confluent Hub
RUN curl -sSL --fail \
    "https://api.hub.confluent.io/api/plugins/confluentinc/kafka-connect-jdbc/versions/10.7.4/archive" \
    -o jdbc.zip \
    && unzip -q jdbc.zip \
    && rm jdbc.zip

# Add PostgreSQL JDBC driver
RUN CONNECTOR_DIR=$(find /downloads -maxdepth 1 -mindepth 1 -type d | head -1) \
    && mkdir -p "${CONNECTOR_DIR}/lib" \
    && curl -sSL --fail \
       "https://jdbc.postgresql.org/download/postgresql-42.7.3.jar" \
       -o "${CONNECTOR_DIR}/lib/postgresql-42.7.3.jar"

# Stage 2: Final image
FROM apache/kafka:3.7.1

USER root

# Install curl for connector REST registration (Alpine-based image)
RUN apk add --no-cache curl

# Create plugin directory and copy downloaded connector
RUN mkdir -p /opt/kafka/plugins
COPY --from=downloader /downloads /opt/kafka/plugins/

# Copy entrypoint that generates config from env vars.
# Strip Windows CRLF line endings (sed -i 's/\r//') so the shebang
# is interpreted correctly on the Alpine-based image.
COPY docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN sed -i 's/\r//' /usr/local/bin/docker-entrypoint.sh \
    && chmod +x /usr/local/bin/docker-entrypoint.sh

# Fix permissions
RUN chown -R appuser:appuser /opt/kafka/plugins

USER appuser

ENTRYPOINT ["/usr/local/bin/docker-entrypoint.sh"]
