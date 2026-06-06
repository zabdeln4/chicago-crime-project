FROM python:3.10-slim

# Java is required for PyFlink
RUN apt-get update && apt-get install -y \
    default-jdk \
    curl \
    wget \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Download Flink SQL Kafka connector JAR (needed by PyFlink)
RUN mkdir -p /opt/flink/lib && \
    wget -q -O /opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar \
    "https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.1.0-1.18/flink-sql-connector-kafka-3.1.0-1.18.jar"

ENV PYFLINK_GATEWAY_DISABLED=0
