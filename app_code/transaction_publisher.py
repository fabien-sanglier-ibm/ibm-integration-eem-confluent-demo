"""Publish generated banking transactions to a Kafka topic (Confluent Cloud).

Connection details are read from the .env file in this directory.

Destinations: use --dest NAME (repeatable) to pick where to publish, e.g. the raw
Confluent cluster and an event gateway. NAME "default" (or no --dest) uses the plain
KAFKA_* variables; any other NAME uses <NAME>_KAFKA_* (see how2run.md).

Usage:
    python transaction_publisher.py            # publishes 100 messages
    python transaction_publisher.py -n 250     # publishes 250 messages
    python transaction_publisher.py --dest confluent --dest gateway
"""

import argparse
import json
import os
import random
import re
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from dotenv import load_dotenv
from faker import Faker

DEFAULT_COUNT = 100
DEFAULT_DEST = "default"
ENV_FILE = Path(__file__).resolve().parent / ".env"

ACCOUNT_TYPES = (["checking", "savings", "credit"], [50, 30, 20])
TXN_TYPES = (["debit", "credit"], [70, 30])
CHANNELS = (["card", "ach", "online", "atm", "wire"], [40, 25, 15, 10, 10])
STATUSES = (["posted", "pending", "declined"], [90, 7, 3])
CATEGORIES = [
    "groceries", "dining", "fuel", "travel", "utilities",
    "payroll", "transfer", "atm-withdrawal", "subscription",
]


def dest_env(name: str, dest: str | None = None, default: str = "", strict: bool = False) -> str:
    """Read env var `name` for a destination.

    For a non-default destination, `<DEST>_<name>` wins. Unless `strict`, a missing value
    falls back to the plain `<name>`. Strict is used for connection settings so a
    gateway destination can never silently reuse the Confluent endpoint or credentials.
    """
    if dest and dest.lower() != DEFAULT_DEST:
        prefix = re.sub(r"[^A-Z0-9]", "_", dest.upper()) + "_"
        value = os.getenv(prefix + name, "").strip()
        if value or strict:
            return value
    return os.getenv(name, default).strip()


def load_connection_config(env_file: Path = ENV_FILE, dest: str | None = None) -> dict:
    """Read connection settings for `dest` from .env and return them as a dict."""
    load_dotenv(env_file)
    dest = dest or os.getenv("KAFKA_DEST", DEFAULT_DEST).strip() or DEFAULT_DEST
    cfg = {
        "dest": dest,
        "bootstrap_servers": dest_env("KAFKA_BOOTSTRAP_SERVERS", dest, strict=True),
        "security_protocol": dest_env("KAFKA_SECURITY_PROTOCOL", dest, "SASL_SSL").upper(),
        "sasl_mechanism": dest_env("KAFKA_SASL_MECHANISM", dest, "PLAIN").upper(),
        "api_key": dest_env("KAFKA_API_KEY", dest, strict=True),
        "api_secret": dest_env("KAFKA_API_SECRET", dest, strict=True),
        "ssl_ca_location": dest_env("KAFKA_SSL_CA_LOCATION", dest, strict=True),
        "ssl_verify": dest_env("KAFKA_SSL_VERIFY", dest, "true").lower() not in ("false", "0", "no"),
        "topic": dest_env("KAFKA_TOPIC", dest, "transaction"),
    }
    required = [("KAFKA_BOOTSTRAP_SERVERS", "bootstrap_servers")]
    if cfg["security_protocol"].startswith("SASL"):
        required += [("KAFKA_API_KEY", "api_key"), ("KAFKA_API_SECRET", "api_secret")]
    missing = [name for name, var in required if not cfg[var]]
    if missing:
        where = "" if dest.lower() == DEFAULT_DEST else f"{re.sub(r'[^A-Z0-9]', '_', dest.upper())}_"
        raise ValueError(
            f"Destination '{dest}': missing required settings in {env_file}: "
            + ", ".join(where + m for m in missing))
    return cfg


def build_client_config(cfg: dict) -> dict:
    """Translate a connection config into librdkafka client properties."""
    conf = {
        "bootstrap.servers": cfg["bootstrap_servers"],
        "security.protocol": cfg["security_protocol"],
        "client.dns.lookup": "use_all_dns_ips",
    }
    if cfg["security_protocol"].startswith("SASL"):
        conf.update({
            "sasl.mechanisms": cfg["sasl_mechanism"],
            "sasl.username": cfg["api_key"],
            "sasl.password": cfg["api_secret"],
        })
    if cfg["ssl_ca_location"]:
        conf["ssl.ca.location"] = cfg["ssl_ca_location"]
    if not cfg["ssl_verify"]:
        conf["enable.ssl.certificate.verification"] = False
        conf["ssl.endpoint.identification.algorithm"] = "none"
    return conf


class TransactionPublisher:
    """Generates banking transactions and publishes them as JSON."""

    def __init__(self, cfg: dict, topic: str | None = None):
        self.dest = cfg["dest"]
        self.topic = topic or cfg["topic"]
        self._faker = Faker()
        self._sent = 0
        self._failed = 0
        self._producer = Producer({
            **build_client_config(cfg),
            "acks": "all",
            "enable.idempotence": False,
        })

    @classmethod
    def from_env(cls, env_file: Path = ENV_FILE, dest: str | None = None) -> "TransactionPublisher":
        return cls(load_connection_config(env_file, dest))

    def generate_transaction(self) -> dict:
        """Build one record shaped like banking-transactions.json."""
        now = datetime.now(timezone.utc)
        return {
            "transactionId": str(uuid.uuid4()),
            "customerId": str(uuid.uuid4()),
            "customerName": self._faker.name(),
            "accountId": str(uuid.uuid4()),
            "accountType": random.choices(*ACCOUNT_TYPES)[0],
            "type": random.choices(*TXN_TYPES)[0],
            "channel": random.choices(*CHANNELS)[0],
            "merchant": self._faker.company(),
            "category": random.choice(CATEGORIES),
            "amount": round(random.gauss(85, 40), 2),
            "currency": "USD",
            "status": random.choices(*STATUSES)[0],
            "timestamp": now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z",
        }

    def generate_record(self) -> dict:
        """Hook for subclasses that publish a different record type."""
        return self.generate_transaction()

    def key_for(self, record: dict) -> str:
        """Hook for subclasses that need a business key; default is a random UUID."""
        return str(uuid.uuid4())

    def _on_delivery(self, err, _msg):
        if err is not None:
            self._failed += 1
            print(f"Delivery failed: {err}", file=sys.stderr)
        else:
            self._sent += 1

    def publish(self, count: int = DEFAULT_COUNT) -> tuple[int, int]:
        """Publish `count` distinct messages. Returns (delivered, failed)."""
        if count < 1:
            raise ValueError("count must be >= 1")
        self._sent = 0
        self._failed = 0
        for _ in range(count):
            record = self.generate_record()
            key = self.key_for(record)
            while True:
                try:
                    self._producer.produce(
                        self.topic,
                        key=key,
                        value=json.dumps(record).encode("utf-8"),
                        on_delivery=self._on_delivery,
                    )
                    break
                except BufferError:
                    self._producer.poll(0.5)  # local queue full; drain and retry
            self._producer.poll(0)
        remaining = self._producer.flush(30)
        if remaining:
            self._failed += remaining
            print(f"{remaining} message(s) not delivered before timeout", file=sys.stderr)
        return self._sent, self._failed


def add_publish_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "-n", "--count", type=int, default=DEFAULT_COUNT,
        help=f"number of messages to publish (default: {DEFAULT_COUNT})",
    )
    parser.add_argument(
        "-d", "--dest", action="append", default=None, metavar="NAME",
        help="destination to publish to; repeat to publish to several "
             "(default: $KAFKA_DEST or 'default')",
    )


def run_publish(args, parser, publisher_cls, topic_var: str | None = None,
                topic_default: str | None = None) -> int:
    """Publish args.count messages to every requested destination.

    topic_var/topic_default override the topic (instead of KAFKA_TOPIC) for subclasses.
    """
    if args.count < 1:
        parser.error("--count must be >= 1")
    exit_code = 0
    for dest in args.dest or [None]:
        try:
            cfg = load_connection_config(dest=dest)
            topic = dest_env(topic_var, cfg["dest"], topic_default) if topic_var else None
            publisher = publisher_cls(cfg, topic)
        except ValueError as exc:
            print(exc, file=sys.stderr)
            return 1
        delivered, failed = publisher.publish(args.count)
        print(f"[{publisher.dest}] Topic '{publisher.topic}': "
              f"requested={args.count} delivered={delivered} failed={failed}")
        if failed:
            exit_code = 2
    return exit_code


def main() -> int:
    parser = argparse.ArgumentParser(description="Publish transaction messages to Kafka.")
    add_publish_args(parser)
    return run_publish(parser.parse_args(), parser, TransactionPublisher)


if __name__ == "__main__":
    sys.exit(main())
