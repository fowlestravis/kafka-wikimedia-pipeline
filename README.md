# kafka-wikimedia-pipeline
Kafka streaming pipeline: Wikimedia recent changes -> Postgres -> dbt -> Metabase

## Run Kafka locally

Requires Docker with Compose v2. The broker is a single-node KRaft cluster (no ZooKeeper). It listens on `127.0.0.1:9092` for clients on your machine, and on `kafka:29092` for other containers in the compose network (see [Run the producer in Docker](#run-the-producer-in-docker)).

Topic auto-creation is disabled, so every topic must be created explicitly before anything writes to it.

Start only the broker and wait until it is healthy:

```sh
docker compose up -d --wait kafka
```

Create a topic `scratch` with 3 partitions, then describe it:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --topic scratch --partitions 3 --replication-factor 1

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe --topic scratch
```

Produce a few messages from the console:

```sh
printf 'hello\nfrom\nkafka\n' | docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic scratch
```

Consume them from the beginning (exits after 3 messages):

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic scratch \
  --from-beginning --max-messages 3
```

With 3 partitions, messages may come back in a different order than they were produced. Kafka only guarantees order within a single partition.

Tear it down. `-v` also deletes the `kafka_data` volume, which wipes all topics and messages. Leave it off to keep your data:

```sh
docker compose down -v
```

## Read the Wikimedia stream

`src/read_stream.py` connects to Wikimedia's [EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams) `recentchange` feed and prints one line per edit. It doesn't use Kafka yet.

Requires Python 3.10+. Set up a virtualenv and install dependencies:

```sh
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Optionally set your own User-Agent. Wikimedia asks clients to identify themselves:

```sh
cp .env.example .env   # then edit WIKI_USER_AGENT
```

Print 20 events (the default), or choose how many with `--count`:

```sh
python src/read_stream.py
python src/read_stream.py --count 5
```

Each line shows timestamp (UTC), wiki, change type, bot or human, user, and page title:

```
2026-11-17T21:04:12Z  enwiki         edit       human  ExampleUser -> Some article
```

Add `--raw` to also print the first event as full JSON, so you can see every field:

```sh
python src/read_stream.py --count 1 --raw
```

If the connection drops, the script retries with exponential backoff (1s, 2s, 4s, ... up to 60s) and resumes from the last event it saw. Press Ctrl-C to stop early.

## Produce the stream into Kafka

`src/producer.py` reads the same stream and publishes each event to the Kafka topic `recentchange`. The key is the event's `wiki` (e.g. `enwiki`) and the value is the event's JSON.

Install dependencies as above, and start the broker (see [Run Kafka locally](#run-kafka-locally)).

Create the topic with 3 partitions. The broker has auto-creation turned off, so the producer fails with `UNKNOWN_TOPIC_OR_PARTITION` until it exists:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic recentchange --partitions 3 --replication-factor 1
```

Run the producer. It runs until Ctrl-C, or stops after `--count` events:

```sh
python src/producer.py
python src/producer.py --count 500
```

Every 100 messages it prints a stats line. `sent` counts messages the broker has acknowledged, so it can lag `produced` a little:

```
[stats] produced=200 sent=199 failed=0 rate=29.7 msg/s
```

On Ctrl-C it waits up to 30 seconds for in-flight messages to be delivered before exiting.

Settings come from the environment or `.env` (see `.env.example`):

| Variable | Default |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `KAFKA_TOPIC` | `recentchange` |
| `WIKI_USER_AGENT` | `kafka-wikimedia-pipeline/0.1 (...)` |

Check that messages arrived, with their key and partition:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic recentchange \
  --from-beginning --max-messages 5 \
  --formatter-property print.key=true --formatter-property print.partition=true
```

## Consume the topic

`src/consumer.py` reads the `recentchange` topic and prints one line per message. It doesn't write anywhere yet.

Install dependencies as above, start the broker, create the topic and run the producer (see [Produce the stream into Kafka](#produce-the-stream-into-kafka)) so there is something to read. Then, in another terminal:

```sh
python src/consumer.py             # run until Ctrl-C
python src/consumer.py --count 10  # stop after 10 messages
```

Each line shows partition, offset, key (the wiki), change type, user, and page title:

```
p1 @3        enwiki         log        ExampleUser -> Some article
```

Lines starting with `[rebalance]` show partitions this consumer gained or lost:

```
[rebalance] gained recentchange[0,1,2]
```

The consumer joins the consumer group `recentchange-printer` and commits its position after every message it prints, so a restart picks up where the last run stopped instead of starting over. The first run of a group starts from the oldest message in the topic.

If a commit lands in the middle of a rebalance, the broker rejects it. The consumer prints a line like this and carries on:

```
[commit skipped] p0 @1234: Commit failed: Broker: Specified group generation id is not valid (ILLEGAL_GENERATION); may be redelivered
```

Nothing is lost. If this consumer keeps the partition, its next commit covers the skipped offset too. If the partition moves, the consumer that gets it starts from the last committed offset, so it prints that message again. Delivery is at-least-once: a message can appear twice, but none is skipped.

To see the group split the work, start a second consumer in another terminal. With 3 partitions, one consumer gives up a partition to the other:

```
[rebalance] lost recentchange[0]
```

Stop it with Ctrl-C (or `kill`, which sends SIGTERM). It finishes the message in hand, commits it, and leaves the group, so the other consumer takes over its partitions straight away.

To read the topic from the beginning again, use a new group name, which has no committed position yet:

```sh
KAFKA_GROUP_ID=recentchange-printer-2 python src/consumer.py --count 10
```

Check the group's committed position and lag per partition:

```sh
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group recentchange-printer
```

Settings come from the environment or `.env` (see `.env.example`):

| Variable | Default |
| --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` |
| `KAFKA_TOPIC` | `recentchange` |
| `KAFKA_GROUP_ID` | `recentchange-printer` |

## Run the producer in Docker

The whole pipeline so far can run in containers instead of a local virtualenv:

```sh
docker compose up --build -d
```

This starts three services, in order:

1. `kafka`: the broker, started first and checked until healthy.
2. `kafka-init`: a one-shot container that creates the `recentchange` topic (3 partitions, `--if-not-exists`, so re-running it is harmless) and exits.
3. `producer`: built from the `Dockerfile`, started only after `kafka-init` exits successfully. It runs continuously (no `--count`) and restarts automatically unless you stop it.

Inside the compose network the producer connects to `kafka:29092`, not `localhost:9092`. `WIKI_USER_AGENT` is taken from `.env` if you have one. The producer publishes no ports.

Follow the producer's stats lines:

```sh
docker compose logs -f producer
```

Read messages from the host with the console consumer command above. Restart the producer with `docker compose restart producer`. On stop it flushes in-flight messages, just like Ctrl-C locally, and on start it reconnects to the stream from the current position, so events published while it was down are not backfilled.

Stop everything (add `-v` to also delete the topic data):

```sh
docker compose down
```

To stop just the producer and keep the broker running for local work: `docker compose stop producer`.

## Run the tests

The tests don't need a broker:

```sh
pip install -r requirements-dev.txt
pytest
```
