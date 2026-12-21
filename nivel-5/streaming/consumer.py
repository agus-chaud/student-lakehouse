"""Read trip events from Kafka and save them in the stream_sink table.

Each event is saved in PostgreSQL first and only then marked as read in Kafka.
A crash in between makes Kafka deliver the event again, and the primary key
(topic, partition, offset) discards the repeated row.

If the topic is deleted and created again, offsets restart at 0: empty
stream_sink too, or the new events will look like repeated ones.

Usage:
    python consumer.py            (Ctrl+C to stop)
"""
import json
import os
import time

from confluent_kafka import Consumer

from common import BOOTSTRAP_SERVERS, TOPIC, connect

GROUP_ID = os.getenv("CONSUMER_GROUP", "stream-sink-loader")
DELAY_SECONDS = float(os.getenv("CONSUMER_DELAY", "0"))

CREATE_SINK = """
    CREATE TABLE IF NOT EXISTS stream_sink (
        kafka_topic     text        NOT NULL,
        kafka_partition integer     NOT NULL,
        kafka_offset    bigint      NOT NULL,
        pickup_hour     timestamp   NOT NULL,
        trip_count      bigint      NOT NULL,
        consumed_at     timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (kafka_topic, kafka_partition, kafka_offset)
    )
"""
INSERT_EVENT = """
    INSERT INTO stream_sink (kafka_topic, kafka_partition, kafka_offset, pickup_hour, trip_count)
    VALUES (%s, %s, %s, %s, %s)
    ON CONFLICT DO NOTHING
"""


def save(conn, msg):
    """Save one event. Returns False if it was already in the table."""
    event = json.loads(msg.value())
    with conn, conn.cursor() as cur:
        cur.execute(INSERT_EVENT, (msg.topic(), msg.partition(), msg.offset(),
                                   event["pickup_hour"], event["trip_count"]))
        return cur.rowcount == 1


def main():
    conn = connect()
    with conn, conn.cursor() as cur:
        cur.execute(CREATE_SINK)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    print(f"[CONSUMER] Esperando eventos de '{TOPIC}'. Ctrl+C para frenar.", flush=True)

    saved = 0
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise SystemExit(f"[ERROR] {msg.error()}")
            is_new = save(conn, msg)
            consumer.commit(message=msg, asynchronous=False)
            saved += is_new
            label = "GUARDADO" if is_new else "REPETIDO"
            print(f"[{label}] offset={msg.offset()}", flush=True)
            time.sleep(DELAY_SECONDS)
    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        conn.close()
        print(f"\n[CONSUMER] Frenado. {saved} eventos nuevos guardados.", flush=True)


if __name__ == "__main__":
    main()
