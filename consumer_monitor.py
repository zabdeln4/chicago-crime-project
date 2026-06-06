#!/usr/bin/env python3
"""
consumer_monitor.py
Prints streaming results from 'crime-aggregates' and 'arrest-alerts' topics.

Usage:
    python consumer_monitor.py                  # both topics
    python consumer_monitor.py --topic crime-aggregates
    python consumer_monitor.py --topic arrest-alerts
"""

import argparse
import json
import os
from datetime import datetime
from kafka import KafkaConsumer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

COLORS = {
    "crime-aggregates": "\033[94m",   # blue
    "arrest-alerts":    "\033[91m",   # red
    "RESET":            "\033[0m",
}


def parse_ts(val) -> str:
    """Handle both ISO string timestamps and epoch-ms integers."""
    try:
        if isinstance(val, (int, float)):
            return datetime.fromtimestamp(val / 1000).strftime("%H:%M:%S")
        # ISO string like "2026-04-01 02:00:00.000"
        return str(val)[11:19]
    except Exception:
        return str(val)


def fmt_agg(msg: dict) -> str:
    ws        = parse_ts(msg.get("window_start", ""))
    we        = parse_ts(msg.get("window_end",   ""))
    wtype     = msg.get("window_type", "window")
    key_name  = msg.get("key_name",  "key")
    key_value = msg.get("key_value", "?")
    incidents = msg.get("incidents", 0)
    arrests   = msg.get("arrests",   0)
    rate      = float(msg.get("arrest_rate", 0) or 0)
    return (
        f"[AGG {wtype} | {ws}–{we}] "
        f"{key_name}={str(key_value):>5}  "
        f"incidents={incidents:>4}  "
        f"arrests/domestic={arrests:>3}  "
        f"rate={rate:.2%}"
    )


def fmt_alert(msg: dict) -> str:
    return (
        f"[ALERT] {msg.get('Primary Type', '?'):20s} | "
        f"Beat={str(msg.get('Beat', '?')):>5} | "
        f"Ward={str(msg.get('Ward', '?')):>3} | "
        f"Arrest={msg.get('Arrest', '?')} | "
        f"ts={msg.get('Date', '?')}"
    )


def run(topics: list):
    consumer = KafkaConsumer(
        *topics,
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="latest",
        group_id="monitor-group",
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    print(f"Monitoring topics: {topics}  (Ctrl-C to stop)\n")
    try:
        for msg in consumer:
            topic = msg.topic
            color = COLORS.get(topic, "")
            reset = COLORS["RESET"]
            data  = msg.value
            try:
                if topic == "crime-aggregates":
                    line = fmt_agg(data)
                else:
                    line = fmt_alert(data)
                print(f"{color}{line}{reset}")
            except Exception as e:
                print(f"[parse error] {e} — raw: {data}")
    except KeyboardInterrupt:
        print("\nMonitor stopped.")
    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default=None, help="Single topic to monitor")
    args = parser.parse_args()
    topics = [args.topic] if args.topic else ["crime-aggregates", "arrest-alerts"]
    run(topics)