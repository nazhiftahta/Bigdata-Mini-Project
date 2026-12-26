# Image Kafka = image cluster (bigdata-node:1.1) + Kafka 3.4.0.
FROM bigdata-node:1.1

USER root
RUN --mount=type=bind,source=kafka_2.12-3.4.0.tgz,target=/tmp/kafka.tgz \
    mkdir -p /usr/local/kafka /var/lib/kafka \
 && tar -xzf /tmp/kafka.tgz -C /usr/local/kafka --strip-components=1 \
 && chown -R praktikan /usr/local/kafka /var/lib/kafka

ENV KAFKA_HOME=/usr/local/kafka
ENV PATH=$PATH:/usr/local/kafka/bin

USER praktikan