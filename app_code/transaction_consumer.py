"""Consume transaction messages from a Kafka topic and print them.

Connection details are read from the .env file in this directory.
Use --dest NAME to consume from a specific destination (e.g. the raw Confluent
cluster or an event gateway); see README.md.

Usage:
    python transaction_consumer.py                    # runs until Ctrl+C
    python transaction_consumer.py --max-messages 100 # stop after 100 messages
    python transaction_consumer.py --timeout 30       # stop after 30s with no messages
    python transaction_consumer.py --dest gateway     # consume via the gateway
"""

import argparse
import json
import sys
import time

from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, Consumer, KafkaError, TopicPartition

from transaction_publisher import (
    ENV_FILE, add_profile_args, build_client_config, load_connection_config,
    print_resolved_settings,
)


FATAL_ERRORS = {
    KafkaError.GROUP_AUTHORIZATION_FAILED,
    KafkaError.TOPIC_AUTHORIZATION_FAILED,
    KafkaError._AUTHENTICATION,
    KafkaError._ALL_BROKERS_DOWN,
    KafkaError.UNKNOWN_TOPIC_OR_PART,
}


class ConsumerFatalError(Exception):
    """Raised for errors that retrying will not fix."""


class TransactionConsumer:
    """Subscribes to the transaction topic and prints each message."""

    entity = "transaction"

    def __init__(self, cfg: dict, debug: bool = False):
        self.dest = cfg["dest"]
        self.topic = cfg["topic"]
        self.use_group = cfg["use_group"]
        self._offset_reset = cfg["offset_reset"]
        conf = {
            **build_client_config(cfg),
            "group.id": cfg["group_id"],
            "auto.offset.reset": cfg["offset_reset"],
        }
        if not self.use_group:
            conf["enable.auto.commit"] = False
        if debug:
            print_resolved_settings(cfg, conf)
        self._consumer = Consumer(conf)

    @classmethod
    def from_env(cls, dest=None, debug: bool = False, profile=None) -> "TransactionConsumer":
        return cls(load_connection_config(ENV_FILE, dest, cls.entity, "consume", profile), debug)

    def _assign_all_partitions(self):
        """Read every partition directly, without joining a consumer group.

        Needed when the endpoint (e.g. an event gateway virtual topic) does not allow
        group coordination. Offsets are not committed, so each run starts from
        auto.offset.reset (earliest = beginning of the topic, latest = new messages only).
        """
        md = self._consumer.list_topics(self.topic, timeout=15)
        topic_md = md.topics.get(self.topic)
        if topic_md is None or topic_md.error is not None:
            raise ConsumerFatalError(f"Topic '{self.topic}' not found or not accessible: "
                                     f"{topic_md.error if topic_md else 'unknown'}")
        start = OFFSET_END if self._offset_reset == "latest" else OFFSET_BEGINNING
        self._consumer.assign([TopicPartition(self.topic, p, start) for p in topic_md.partitions])

    def consume(self, max_messages=None, idle_timeout=None) -> int:
        """Print messages until Ctrl+C, max_messages, or idle_timeout seconds without data."""
        if self.use_group:
            self._consumer.subscribe([self.topic])
        else:
            self._assign_all_partitions()
        count = 0
        last_message = time.monotonic()
        try:
            while max_messages is None or count < max_messages:
                msg = self._consumer.poll(1.0)
                if msg is None:
                    if idle_timeout and time.monotonic() - last_message > idle_timeout:
                        print(f"No messages for {idle_timeout}s, stopping.")
                        break
                    continue
                if msg.error():
                    err = msg.error()
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    if not self.use_group and err.code() == KafkaError.GROUP_AUTHORIZATION_FAILED:
                        continue  # no group is used, so the coordinator lookup is irrelevant
                    if err.code() in FATAL_ERRORS or err.fatal():
                        raise ConsumerFatalError(self._explain(err))
                    print(f"Consumer error (continuing): {err}", file=sys.stderr)
                    continue
                last_message = time.monotonic()
                count += 1
                self._print(msg)
        except KeyboardInterrupt:
            print("\nInterrupted, closing consumer.")
        finally:
            self._consumer.close()
        return count

    def _explain(self, err) -> str:
        hints = {
            KafkaError.GROUP_AUTHORIZATION_FAILED: (
                "The API key lacks READ permission on the consumer group. Grant READ on the "
                "group (or a matching prefix) and READ on the topic, or change KAFKA_GROUP_ID."
            ),
            KafkaError.TOPIC_AUTHORIZATION_FAILED: (
                f"The API key lacks READ permission on topic '{self.topic}'."
            ),
            KafkaError._AUTHENTICATION: "Authentication failed. Check KAFKA_API_KEY and KAFKA_API_SECRET.",
            KafkaError._ALL_BROKERS_DOWN: "Cannot reach the brokers. Check KAFKA_BOOTSTRAP_SERVERS and network access.",
            KafkaError.UNKNOWN_TOPIC_OR_PART: f"Topic '{self.topic}' does not exist.",
        }
        hint = hints.get(err.code())
        return f"{err}" + (f"\nHint: {hint}" if hint else "")

    @staticmethod
    def _print(msg):
        key = msg.key().decode("utf-8") if msg.key() else None
        try:
            value = json.dumps(json.loads(msg.value().decode("utf-8")), indent=2)
        except (ValueError, UnicodeDecodeError, AttributeError):
            value = repr(msg.value())
        print(f"[partition={msg.partition()} offset={msg.offset()}] key={key}\n{value}\n")


def add_consume_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--max-messages", type=int, default=None,
                        help="stop after this many messages")
    parser.add_argument("--timeout", type=float, default=None,
                        help="stop after this many seconds without a message")
    parser.add_argument("-d", "--dest", default=None, metavar="NAME",
                        help="destination to consume from (default: $KAFKA_DEST or 'default')")
    add_profile_args(parser, "consume")


def run_consume(args, build_consumer) -> int:
    """Build a consumer from args and run it, mapping errors to exit codes."""
    try:
        consumer = build_consumer(args.dest, args.debug, args.profile)
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 1
    try:
        total = consumer.consume(args.max_messages, args.timeout)
    except ConsumerFatalError as exc:
        print(f"Consumer stopped: {exc}", file=sys.stderr)
        return 2
    print(f"[{consumer.dest}] Consumed {total} message(s) from '{consumer.topic}'.")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Consume and print transaction messages.")
    add_consume_args(parser)
    return run_consume(parser.parse_args(), TransactionConsumer.from_env)


if __name__ == "__main__":
    sys.exit(main())
