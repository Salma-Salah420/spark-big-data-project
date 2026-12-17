"""Manual Kafka input for the demo, used when NiFi is stopped.

Watches a folder (default: manual-kafka/). Every file created there is read as
UTF-8, one JSON event per line, in the same six-field format NiFi publishes:

    {"id":"manual-kafka-001","mag":4.8,"place":"...","time":"__NOW__","depth":12.0,"level":"ALERT"}

"time":"__NOW__" (or a missing time) is replaced by the current time in epoch
milliseconds, so the event lands in a current Spark window. Lines that are not
valid JSON, miss a field, or carry a level other than ALERT/NORMAL are rejected
and reported; valid lines are sent to the topic unchanged otherwise.

Based on the producer shown in the section (watchdog + KafkaProducer).
Install: pip install -r tools/requirements.txt
Run:     python tools/manual_producer.py --topic quake-events
"""
import argparse
import json
import os
import time

from kafka import KafkaProducer
from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer

FIELDS = ("id", "mag", "place", "time", "depth", "level")


def prepare(line):
    """Return (message_bytes, None) for a valid line, or (None, reason)."""
    try:
        event = json.loads(line)
    except json.JSONDecodeError as error:
        return None, f"not JSON ({error.msg})"
    if not isinstance(event, dict):
        return None, "not a JSON object"
    if event.get("time") in (None, "__NOW__"):
        event["time"] = int(time.time() * 1000)
    missing = [field for field in FIELDS if event.get(field) in (None, "")]
    if missing:
        return None, "missing " + ", ".join(missing)
    if event["level"] not in ("ALERT", "NORMAL"):
        return None, "level must be ALERT or NORMAL"
    for field in ("mag", "depth", "time"):
        if isinstance(event[field], bool) or not isinstance(event[field], (int, float)):
            return None, f"{field} must be a number"
    message = {field: event[field] for field in FIELDS}
    return json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8"), None


class FileEventHandler(FileSystemEventHandler):
    def __init__(self, producer, topic):
        self.producer, self.topic = producer, topic

    def on_created(self, event):
        if event.is_directory:
            return
        time.sleep(0.5)  # let the editor finish writing the file
        print(f"[FILE DETECTED] {event.src_path}", flush=True)
        sent = rejected = 0
        try:
            with open(event.src_path, encoding="utf-8-sig") as file:
                for number, line in enumerate(file, 1):
                    line = line.strip()
                    if not line:
                        continue
                    message, reason = prepare(line)
                    if message is None:
                        rejected += 1
                        print(f"[REJECTED] line {number}: {reason}", flush=True)
                        continue
                    self.producer.send(self.topic, value=message)
                    sent += 1
                    print(f"[SENT] {message.decode('utf-8')}", flush=True)
            self.producer.flush()
            print(f"[INFO] {sent} sent, {rejected} rejected to topic {self.topic}\n", flush=True)
        except Exception as error:  # keep watching after a bad file
            print(f"[ERROR] {error}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default="quake-events")
    parser.add_argument("--folder", default="manual-kafka")
    args = parser.parse_args()

    os.makedirs(args.folder, exist_ok=True)
    producer = KafkaProducer(bootstrap_servers=args.bootstrap)
    observer = Observer()
    observer.schedule(FileEventHandler(producer, args.topic), args.folder, recursive=False)
    observer.start()
    print(f"[WATCHING] {os.path.abspath(args.folder)} -> {args.topic} on {args.bootstrap}", flush=True)
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        observer.stop()
    observer.join()
    producer.close()


if __name__ == "__main__":
    main()
