FROM flink:1.18-scala_2.12-java11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Kafka SQL connector (uber JAR — includes all deps)
RUN curl -sSL --fail \
    "https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.18/flink-sql-connector-kafka-3.0.2-1.18.jar" \
    -o /opt/flink/lib/flink-sql-connector-kafka-3.0.2-1.18.jar

# S3 filesystem plugin — required for state.backend: rocksdb + S3 checkpoint dir.
# The JAR ships in /opt/flink/opt/ but must be copied to the plugins/ folder
# so Flink's plugin classloader activates it at startup.
RUN mkdir -p /opt/flink/plugins/s3-fs-hadoop \
    && cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/

# Bundle SQL job and custom entrypoint
RUN mkdir -p /opt/flink/sql
COPY segment_aggregation.sql /opt/flink/sql/segment_aggregation.sql
COPY flink-entrypoint.sh /usr/local/bin/flink-entrypoint.sh
RUN sed -i 's/\r//' /usr/local/bin/flink-entrypoint.sh \
    && chmod +x /usr/local/bin/flink-entrypoint.sh

USER flink

# The JM container uses this entrypoint to start JM + auto-submit SQL job.
# The TM container overrides ENTRYPOINT back to the default flink startup.
ENTRYPOINT ["/usr/local/bin/flink-entrypoint.sh"]
