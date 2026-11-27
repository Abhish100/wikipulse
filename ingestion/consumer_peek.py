import json

from confluent_kafka import Consumer

consumer = Consumer({
    "bootstrap.servers": "localhost:19092",
    "group.id": "peek",
    "auto.offset.reset": "earliest",  # start from the oldest stored message
    "enable.auto.commit": False,      # don't save our reading position
})
consumer.subscribe(["wiki.edits"])

count = 0
empty_polls = 0
try:
    while count < 10 and empty_polls < 30:
        msg = consumer.poll(1.0)  # wait up to 1 second
        if msg is None:
            empty_polls += 1
            continue
        if msg.error():
            print(f"Error: {msg.error()}")
            empty_polls += 1
            continue

        event = json.loads(msg.value())
        count += 1
        print(f"{count}. [{event.get('wiki')}] {event.get('type')}: {event.get('title')}")
        print(f"   by {event.get('user')} | bot: {event.get('bot')} | partition: {msg.partition()}")
finally:
    consumer.close()

print(f"Done. Read {count} messages.")
