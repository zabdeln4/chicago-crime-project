#!/usr/bin/env python3
"""
flink_job.py  — Table API version (stable, no type-cast issues)
Uses Flink SQL Table API which handles all Java/Python type conversions internally.

Pipelines:
  A. 1-minute tumbling window → incidents & arrests per Beat
  B. 5-minute sliding window  → domestic incident count per Ward
  C. Filter → high-priority crime alerts → arrest-alerts topic
"""

import os
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
JAR_PATH  = "/opt/flink/lib/flink-sql-connector-kafka-3.1.0-1.18.jar"

def main():
    print("Submitting PyFlink Chicago Crime job (Table API)...")

    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.add_jars(f"file://{JAR_PATH}")

    t_env = StreamTableEnvironment.create(env)

    # ── Source Table: reads from crime-events Kafka topic ─────────────────
    t_env.execute_sql(f"""
        CREATE TABLE crime_events (
            `Case Number`          STRING,
            `Date`                 STRING,
            `Block`                STRING,
            `IUCR`                 STRING,
            `Primary Type`         STRING,
            `Description`          STRING,
            `Location Description` STRING,
            `Arrest`               STRING,
            `Domestic`             STRING,
            `Beat`                 STRING,
            `Ward`                 STRING,
            `FBI Code`             STRING,
            `X Coordinate`         STRING,
            `Y Coordinate`         STRING,
            `Latitude`             STRING,
            `Longitude`            STRING,
            proc_time              AS PROCTIME()
        ) WITH (
            'connector'                     = 'kafka',
            'topic'                         = 'crime-events',
            'properties.bootstrap.servers'  = '{BOOTSTRAP}',
            'properties.group.id'           = 'flink-table-consumer',
            'scan.startup.mode'             = 'earliest-offset',
            'format'                        = 'json',
            'json.ignore-parse-errors'      = 'true',
            'json.map-null-key.mode'        = 'DROP'
        )
    """)

    # ── Sink A: crime-aggregates topic ────────────────────────────────────
    t_env.execute_sql(f"""
        CREATE TABLE crime_aggregates (
            window_start   TIMESTAMP(3),
            window_end     TIMESTAMP(3),
            window_type    STRING,
            key_name       STRING,
            key_value      STRING,
            incidents      BIGINT,
            arrests        BIGINT,
            arrest_rate    DOUBLE
        ) WITH (
            'connector'                     = 'kafka',
            'topic'                         = 'crime-aggregates',
            'properties.bootstrap.servers'  = '{BOOTSTRAP}',
            'format'                        = 'json'
        )
    """)

    # ── Sink B: arrest-alerts topic ───────────────────────────────────────
    t_env.execute_sql(f"""
        CREATE TABLE arrest_alerts (
            `Case Number`  STRING,
            `Date`         STRING,
            `Primary Type` STRING,
            `Beat`         STRING,
            `Ward`         STRING,
            `Arrest`       STRING,
            `Domestic`     STRING
        ) WITH (
            'connector'                     = 'kafka',
            'topic'                         = 'arrest-alerts',
            'properties.bootstrap.servers'  = '{BOOTSTRAP}',
            'format'                        = 'json'
        )
    """)

    # ── Sink C: output file for inspection ────────────────────────────────
    os.makedirs("/app/output", exist_ok=True)
    t_env.execute_sql("""
        CREATE TABLE aggregates_file (
            window_start   TIMESTAMP(3),
            window_end     TIMESTAMP(3),
            window_type    STRING,
            key_name       STRING,
            key_value      STRING,
            incidents      BIGINT,
            arrests        BIGINT,
            arrest_rate    DOUBLE
        ) WITH (
            'connector' = 'filesystem',
            'path'      = '/app/output/aggregates',
            'format'    = 'json'
        )
    """)

    # ── Pipeline A: 1-min tumbling window, incidents & arrests per Beat ───
    print("  Starting Pipeline A: Beat aggregates (1-min tumbling window)...")
    t_env.execute_sql("""
        INSERT INTO crime_aggregates
        SELECT
            TUMBLE_START(proc_time, INTERVAL '1' MINUTE)  AS window_start,
            TUMBLE_END(proc_time,   INTERVAL '1' MINUTE)  AS window_end,
            '1min_tumbling'                                AS window_type,
            'beat'                                         AS key_name,
            `Beat`                                         AS key_value,
            COUNT(*)                                       AS incidents,
            SUM(CASE WHEN UPPER(`Arrest`) = 'Y' OR UPPER(`Arrest`) = 'TRUE' THEN 1 ELSE 0 END) AS arrests,
            CAST(
                SUM(CASE WHEN UPPER(`Arrest`) = 'Y' OR UPPER(`Arrest`) = 'TRUE' THEN 1 ELSE 0 END) AS DOUBLE
            ) / COUNT(*) AS arrest_rate
        FROM crime_events
        GROUP BY
            TUMBLE(proc_time, INTERVAL '1' MINUTE),
            `Beat`
    """)

    # ── Pipeline B: 5-min sliding window, domestic incidents per Ward ─────
    print("  Starting Pipeline B: Domestic incidents per Ward (5-min sliding)...")
    t_env.execute_sql("""
        INSERT INTO crime_aggregates
        SELECT
            HOP_START(proc_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE) AS window_start,
            HOP_END(proc_time,   INTERVAL '1' MINUTE, INTERVAL '5' MINUTE) AS window_end,
            '5min_sliding'  AS window_type,
            'ward'          AS key_name,
            `Ward`          AS key_value,
            COUNT(*)        AS incidents,
            SUM(CASE WHEN UPPER(`Domestic`) = 'Y' OR UPPER(`Domestic`) = 'TRUE' THEN 1 ELSE 0 END) AS arrests,
            CAST(
                SUM(CASE WHEN UPPER(`Domestic`) = 'Y' OR UPPER(`Domestic`) = 'TRUE' THEN 1 ELSE 0 END) AS DOUBLE
            ) / COUNT(*) AS arrest_rate
        FROM crime_events
        GROUP BY
            HOP(proc_time, INTERVAL '1' MINUTE, INTERVAL '5' MINUTE),
            `Ward`
    """)

    # ── Pipeline C: Alert filter for high-priority crimes ─────────────────
    print("  Starting Pipeline C: High-priority crime alerts...")
    t_env.execute_sql("""
        INSERT INTO arrest_alerts
        SELECT
            `Case Number`,
            `Date`,
            `Primary Type`,
            `Beat`,
            `Ward`,
            `Arrest`,
            `Domestic`
        FROM crime_events
        WHERE UPPER(`Primary Type`) IN (
            'HOMICIDE', 'BATTERY', 'ASSAULT', 'ROBBERY', 'KIDNAPPING'
        )
    """)

    print("All pipelines running. Waiting for data...")
    print("  -> Check Kafka UI at http://localhost:8090")
    print("  -> Check Flink UI at http://localhost:8081")
    print("  -> Monitor with: python consumer_monitor.py")

    # Keep alive
    import time
    try:
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        print("\nJob stopped.")

if __name__ == "__main__":
    main()