FROM apache/flink:1.18.1-scala_2.12-java11

USER root

RUN apt-get update && \
    apt-get install -y curl wget && \
    rm -rf /var/lib/apt/lists/*

# Bake the Kafka connector JAR directly into this image's lib dir
RUN wget -q -P /opt/flink/lib \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar

RUN chmod 777 /opt/flink/conf

WORKDIR /opt/flink/job
COPY job.sql .

CMD ["/bin/bash", "-c", "\
    echo 'Waiting for JobManager...' && \
    until curl -sf http://flink-jobmanager:8081/overview > /dev/null; do \
        echo '  not ready, retrying in 5s...'; sleep 5; \
    done && \
    sed -i 's|^jobmanager.rpc.address:.*|jobmanager.rpc.address: flink-jobmanager|' /opt/flink/conf/flink-conf.yaml && \
    grep -q 'rest.address' /opt/flink/conf/flink-conf.yaml \
        && sed -i 's|^rest.address:.*|rest.address: flink-jobmanager|' /opt/flink/conf/flink-conf.yaml \
        || echo 'rest.address: flink-jobmanager' >> /opt/flink/conf/flink-conf.yaml && \
    grep -q '^rest.port' /opt/flink/conf/flink-conf.yaml \
        && sed -i 's|^rest.port:.*|rest.port: 8081|' /opt/flink/conf/flink-conf.yaml \
        || echo 'rest.port: 8081' >> /opt/flink/conf/flink-conf.yaml && \
    echo 'Submitting SQL job...' && \
    /opt/flink/bin/sql-client.sh -f /opt/flink/job/job.sql && \
    echo 'SQL job submitted successfully.' && \
    tail -f /dev/null \
"]
