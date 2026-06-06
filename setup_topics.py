#!/usr/bin/env python3
"""
setup_topics.py
Creates the Kafka topics needed for the Chicago Crime streaming pipeline.
Run this once before starting the producer or Flink job.
"""

from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
import os, time

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

TOPICS = [
    NewTopic(name="crime-events",       num_partitions=3, replication_factor=1),
    NewTopic(name="crime-aggregates",   num_partitions=1, replication_factor=1),
    NewTopic(name="arrest-alerts",      num_partitions=1, replication_factor=1),
]

def main():
    print(f"Connecting to Kafka at {BOOTSTRAP} ...")
    for attempt in range(10):
        try:
            admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP)
            break
        except Exception as e:
            print(f"  Attempt {attempt+1}/10 failed: {e}. Retrying in 3s...")
            time.sleep(3)
    else:
        raise RuntimeError("Could not connect to Kafka after 10 attempts.")

    for topic in TOPICS:
        try:
            admin.create_topics([topic])
            print(f"  Created topic: {topic.name}")
        except TopicAlreadyExistsError:
            print(f"  Topic already exists: {topic.name}")

    admin.close()
    print("Done.")

if __name__ == "__main__":
    main()
