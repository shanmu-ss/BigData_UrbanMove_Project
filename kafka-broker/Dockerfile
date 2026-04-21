# ============================================================
#  UrbanMove Kafka Broker — KRaft mode (no ZooKeeper)
#  Base: apache/kafka:3.7.1 (single-node broker + controller)
#  Topics auto-created via startup script
# ============================================================
FROM apache/kafka:3.7.1

USER root

COPY kafka-start.sh /usr/local/bin/kafka-start.sh
RUN sed -i 's/\r//' /usr/local/bin/kafka-start.sh && chmod +x /usr/local/bin/kafka-start.sh

USER appuser

ENTRYPOINT ["/usr/local/bin/kafka-start.sh"]
