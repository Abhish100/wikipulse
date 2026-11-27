import json
import os
import sys
import time

import requests
from confluent_kafka import Producer

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
# Wikimedia asks clients to give contact details. Set this outside the code.
CONTACT = os.environ.get("WIKI_CONTACT")
if not CONTACT:
    sys.exit("Set WIKI_CONTACT to your email or project URL, then run again.")
HEADERS = {"User-Agent": f"WikiPulse/0.1 ({CONTACT})"}
TOPIC = "wiki.edits"

producer = Producer({"bootstrap.servers": "localhost:19092"})


def on_delivery(err, msg):
    if err:
        print(f"Delivery failed: {err}", flush=True)


def stream():
    last_id = None
    count = 0
    while True:
        headers = dict(HEADERS)
        if last_id:
            headers["Last-Event-ID"] = last_id  # resume after a disconnect
        try:
            print("Connecting to Wikimedia...", flush=True)
            with requests.get(URL, headers=headers, stream=True,
                              timeout=(10, 60)) as r:
                r.raise_for_status()
                r.encoding = "utf-8"
                print("Connected. Waiting for events...", flush=True)
                event_id = None
                for line in r.iter_lines(chunk_size=1024, decode_unicode=True,
                                         delimiter="\n"):
                    if line.startswith("id:"):
                        event_id = line[3:].strip()
                    elif line.startswith("data:"):
                        event = json.loads(line[5:])
                        if event["meta"].get("domain") != "canary":  # skip test events
                            producer.produce(
                                TOPIC,
                                key=event["meta"]["id"],
                                value=json.dumps(event),
                                on_delivery=on_delivery,
                            )
                            count += 1
                            if count % 100 == 0:
                                print(f"Queued {count} events", flush=True)
                        producer.poll(0)
                        last_id = event_id or last_id
        except requests.RequestException as e:
            print(f"Connection problem: {e}", flush=True)
        time.sleep(5)


if __name__ == "__main__":
    try:
        stream()
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(10)
