"""Read the Kafka topic of Wikimedia recentchange events and print one line each.

Usage:
    python src/consumer.py              # run until Ctrl-C
    python src/consumer.py --count 50   # stop after 50 messages
"""

import argparse
import json
import os
import signal
import sys

from confluent_kafka import Consumer, KafkaError, KafkaException
from dotenv import load_dotenv

DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_TOPIC = "recentchange"
DEFAULT_GROUP_ID = "recentchange-printer"
POLL_TIMEOUT = 1.0  # seconds; also how often we notice a shutdown request

# Commit errors that mean "the group is rebalancing, or already has without
# us": our generation is stale, or we've been removed from the group. Skipping
# the commit loses nothing. If we keep the partition, our next successful
# commit covers this offset too (commits are a position, not per message). If
# the partition moves, its new owner resumes from the last committed offset
# and reads this message again.
REBALANCE_COMMIT_ERRORS = {
    KafkaError.ILLEGAL_GENERATION,
    KafkaError.UNKNOWN_MEMBER_ID,
    KafkaError.REBALANCE_IN_PROGRESS,
}


def _text(value):
    """Decode bytes for display; None becomes "-"."""
    if value is None:
        return "-"
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def format_line(partition, offset, key, value):
    """One compact line for a message: partition, offset, key, type, user, title.

    `key` and `value` are the raw bytes from Kafka (either may be None). A value
    that isn't a JSON object still gets a line, so one bad message can't stop
    the consumer.
    """
    head = f"p{partition} @{offset:<8} {_text(key):<14}"
    try:
        event = json.loads(value) if value is not None else None
    except (ValueError, TypeError):
        event = None
    if not isinstance(event, dict):
        size = len(value) if value is not None else 0
        return f"{head} (value is not a JSON object, {size} bytes)"
    return (
        f"{head} {_text(event.get('type', '?')):<10} "
        f"{_text(event.get('user', '?'))} -> {_text(event.get('title', '?'))}"
    )


def format_partitions(partitions):
    """[TopicPartition(recentchange, 0), ...] -> "recentchange[0,2]"."""
    by_topic = {}
    for tp in partitions:
        by_topic.setdefault(tp.topic, []).append(tp.partition)
    return ", ".join(
        f"{topic}[{','.join(str(p) for p in sorted(parts))}]"
        for topic, parts in sorted(by_topic.items())
    )


def on_assign(consumer, partitions):
    # With the cooperative-sticky strategy, `partitions` is only what this
    # consumer just gained, not its whole assignment. Returning without calling
    # assign() lets the client apply the assignment itself.
    if partitions:
        print(f"[rebalance] gained {format_partitions(partitions)}", flush=True)


def on_revoke(consumer, partitions):
    # Called when partitions are taken away (another consumer joined, or we're
    # closing). Offsets are already committed per message, so nothing to flush.
    if partitions:
        print(f"[rebalance] lost {format_partitions(partitions)}", flush=True)


def make_consumer(bootstrap_servers, group_id):
    return Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            # Where to start when the group has no committed offset for a
            # partition (first run, or after the offsets expire).
            "auto.offset.reset": "earliest",
            # We commit ourselves, after each message is printed.
            "enable.auto.commit": False,
            # Move only the partitions that need to move during a rebalance,
            # instead of revoking everything from everyone and reassigning.
            "partition.assignment.strategy": "cooperative-sticky",
            # The compose broker only listens on 127.0.0.1, but "localhost" can
            # resolve to ::1 first, which logs connection-refused noise.
            "broker.address.family": "v4",
        }
    )


def commit(consumer, msg):
    """Commit msg's offset synchronously. Return False if a rebalance got in the way.

    A rebalance-related failure is printed and swallowed, and the consumer keeps
    going: at worst the message is delivered again (see REBALANCE_COMMIT_ERRORS).
    Any other error is raised.
    """
    try:
        # Commits offset msg.offset() + 1: "next time, start after this one".
        consumer.commit(message=msg, asynchronous=False)
        return True
    except KafkaException as e:
        error = e.args[0] if e.args else None
        if not isinstance(error, KafkaError) or error.code() not in REBALANCE_COMMIT_ERRORS:
            raise
        print(
            f"[commit skipped] p{msg.partition()} @{msg.offset()}: {error.str()} "
            f"({error.name()}); may be redelivered",
            flush=True,
        )
        return False


def consume(consumer, shutdown, count=None, progress=None):
    """Poll, print and commit until shutdown is requested or `count` messages are printed.

    Returns the number of messages printed. `progress`, if given, is a
    one-element list kept up to date with that number, so the caller can still
    report it if this raises.
    """
    printed = 0
    while not shutdown.requested:
        msg = consumer.poll(POLL_TIMEOUT)
        if msg is None:
            continue
        if msg.error():
            if msg.error().fatal():
                raise KafkaException(msg.error())
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"[error] {msg.error()}", file=sys.stderr)
            continue

        print(
            format_line(msg.partition(), msg.offset(), msg.key(), msg.value()),
            flush=True,
        )
        commit(consumer, msg)
        printed += 1
        if progress is not None:
            progress[0] = printed
        if count is not None and printed >= count:
            break
    return printed


class Shutdown:
    """Set by SIGINT/SIGTERM; the poll loop checks it between messages."""

    def __init__(self):
        self.requested = False

    def request(self, signum, frame):
        self.requested = True


def main():
    load_dotenv()
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--count", type=int, help="stop after N messages (default: run until Ctrl-C)"
    )
    args = parser.parse_args()
    if args.count is not None and args.count < 1:
        parser.error("--count must be at least 1")

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS") or DEFAULT_BOOTSTRAP_SERVERS
    topic = os.environ.get("KAFKA_TOPIC") or DEFAULT_TOPIC
    group_id = os.environ.get("KAFKA_GROUP_ID") or DEFAULT_GROUP_ID

    # Ctrl-C (SIGINT) and `docker stop`/`kill` (SIGTERM) only set a flag, so the
    # message in hand is always printed and its commit attempted before we leave.
    shutdown = Shutdown()
    signal.signal(signal.SIGINT, shutdown.request)
    signal.signal(signal.SIGTERM, shutdown.request)

    consumer = make_consumer(bootstrap, group_id)
    consumer.subscribe([topic], on_assign=on_assign, on_revoke=on_revoke)
    print(
        f"Consuming topic {topic!r} on {bootstrap} as group {group_id!r}",
        file=sys.stderr,
    )

    printed = [0]  # updated by consume(), so it's right even if consume() raises
    try:
        consume(consumer, shutdown, args.count, progress=printed)
    finally:
        if shutdown.requested:
            print("\nShutting down...", file=sys.stderr)
        # Leave the group now, so its partitions are handed to other members
        # right away instead of after the session times out.
        consumer.close()
        print(f"Printed {printed[0]} message(s)", file=sys.stderr)


if __name__ == "__main__":
    main()
