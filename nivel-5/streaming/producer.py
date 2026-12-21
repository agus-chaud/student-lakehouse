"""Send one week of gold_hourly_demand to Kafka, one event per hour of data.

The pause between events simulates live traffic. The date is the key, so all
the hours of a day go to the same partition and keep their order.

Usage:
    python producer.py
"""
import json
import os
import sys
import time

from confluent_kafka import Producer

from common import BOOTSTRAP_SERVERS, TOPIC, connect

START, END = "2024-01-01", "2024-01-08"  # END is not included
DELAY_SECONDS = float(os.getenv("PRODUCER_DELAY", "0.3"))

delivered = 0


def on_delivery(err, msg):
    global delivered
    if err:
        print(f"[FALLO] {err}")
        return
    delivered += 1
    print(f"[ENTREGADO] offset={msg.offset()} key={msg.key().decode()}")


def read_rows():
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT pickup_hour, trip_count FROM gold_hourly_demand "
                "WHERE pickup_hour >= %s AND pickup_hour < %s ORDER BY pickup_hour",
                (START, END),
            )
            return cur.fetchall()
    finally:
        conn.close()


def main():
    rows = read_rows()
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    for pickup_hour, trip_count in rows:
        event = {"pickup_hour": str(pickup_hour), "trip_count": trip_count}
        producer.produce(TOPIC, key=str(pickup_hour.date()), value=json.dumps(event),
                         on_delivery=on_delivery)
        producer.poll(0)
        time.sleep(DELAY_SECONDS)
    producer.flush(30)

    trips = sum(trip_count for _, trip_count in rows)
    print(f"\n[PRODUCER] {delivered} de {len(rows)} eventos entregados, {trips} viajes.")
    if delivered != len(rows):
        sys.exit(1)


if __name__ == "__main__":
    main()
