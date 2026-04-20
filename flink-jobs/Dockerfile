FROM flink:1.18-scala_2.12-java11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Kafka SQL connector (uber JAR — includes all deps)
RUN curl -sSL --fail \
    "https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.0.2-1.18/flink-sql-connector-kafka-3.0.2-1.18.jar" \
    -o /opt/flink/lib/flink-sql-connector-kafka-3.0.2-1.18.jar

USER flink
