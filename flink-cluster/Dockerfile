FROM apache/flink:1.18.1-scala_2.12-java11

USER root

RUN apt-get update && apt-get install -y wget && rm -rf /var/lib/apt/lists/*

# Bake Kafka connector JAR into JM and TM images so SQL jobs can find it
RUN wget -q -P /opt/flink/lib \
    https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar
