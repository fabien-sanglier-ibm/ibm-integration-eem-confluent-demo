"""Publish generated banking transactions to a Kafka topic (Confluent Cloud).

Connection details are read from the .env file in this directory.

Destinations: use --dest NAME (repeatable) to pick where to publish, e.g. the raw
Confluent cluster and an event gateway. NAME "default" (or no --dest) uses the plain
KAFKA_* variables; any other NAME uses <NAME>_KAFKA_* (see README.md).

Each of the four roles (transaction/customer x publish/consume) can have its own API
key/secret, topic and group id: <DEST>_<ENTITY>_<ACTION>_<SETTING>, e.g.
GATEWAY_TRANSACTION_CONSUME_API_KEY (see README.md).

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


# Per entity: (topic var, default topic, group var, default group). These are the
# settings used when no role-specific <DEST>_<ENTITY>_<ACTION>_* variable is set.
ENTITIES = {
    "transaction": ("KAFKA_TOPIC", "transaction", "KAFKA_GROUP_ID", "transaction-consumer-group"),
    "customer": ("CUSTOMER_TOPIC", "customer_data", "CUSTOMER_GROUP_ID", "cus-consumer-group"),
}


def _prefix(dest: str | None, *parts: str) -> str:
    """Upper-cased env var prefix: <DEST>_<parts...>_ (no DEST part for 'default')."""
    names = [] if not dest or dest.lower() == DEFAULT_DEST else [dest]
    names += parts
    return re.sub(r"[^A-Z0-9]", "_", "_".join(names).upper()) + "_" if names else ""


def dest_env(name: str, dest: str | None = None, default: str = "", strict: bool = False) -> str:
    """Read env var `name` for a destination.

    For a non-default destination, `<DEST>_<name>` wins. Unless `strict`, a missing value
    falls back to the plain `<name>`. Strict is used for connection settings so a
    gateway destination can never silently reuse the Confluent endpoint or credentials.
    """
    if dest and dest.lower() != DEFAULT_DEST:
        value = os.getenv(_prefix(dest) + name, "").strip()
        if value or strict:
            return value
    return os.getenv(name, default).strip()


def role_env(name: str, dest: str | None, entity: str, action: str | None,
             profile: str | None = None) -> str:
    """Read `<DEST>_[<PROFILE>_]<ENTITY>_<ACTION>_<name>` (no DEST part for 'default')."""
    if not action:
        return ""
    parts = ([profile] if profile else []) + [entity, action]
    return os.getenv(_prefix(dest, *parts) + name, "").strip()


def load_connection_config(env_file: Path = ENV_FILE, dest: str | None = None,
                           entity: str = "transaction", action: str | None = None,
                           profile: str | None = None) -> dict:
    """Read connection settings for `dest` and one role (entity + action) from .env.

    Lookup order for the API key/secret (always as a pair, never from another destination):
      1. <DEST>_<ENTITY>_<ACTION>_API_KEY / _API_SECRET
      2. <DEST>_KAFKA_API_KEY / _API_SECRET          (plain KAFKA_* for 'default')
    Lookup order for topic, group id and use-group:
      1. <DEST>_<ENTITY>_<ACTION>_TOPIC / _GROUP_ID / _USE_GROUP
      2. the destination-level variable (KAFKA_TOPIC / CUSTOMER_TOPIC, KAFKA_GROUP_ID /
         CUSTOMER_GROUP_ID, KAFKA_USE_GROUP), then the plain one, then the built-in default.
    With a profile (an extra client identity such as "partnerA"), the same variables are
    read as <DEST>_<PROFILE>_<ENTITY>_<ACTION>_*. The API key/secret and the TOPIC come ONLY
    from the profile (all required), never from the base role or destination level, so one
    client can never silently run with another client's credentials or read another
    client's topic. Group id and use-group check the profile first, then fall back as above.
    """
    load_dotenv(env_file)
    dest = dest or os.getenv("KAFKA_DEST", DEFAULT_DEST).strip() or DEFAULT_DEST
    topic_var, topic_default, group_var, group_default = ENTITIES[entity]

    def role(name):
        return (profile and role_env(name, dest, entity, action, profile)) \
            or role_env(name, dest, entity, action)

    if profile:
        api_key = role_env("API_KEY", dest, entity, action, profile)
        api_secret = role_env("API_SECRET", dest, entity, action, profile)
    else:
        api_key, api_secret = role("API_KEY"), role("API_SECRET")
        if not (api_key or api_secret):
            api_key = dest_env("KAFKA_API_KEY", dest, strict=True)
            api_secret = dest_env("KAFKA_API_SECRET", dest, strict=True)
    use_group = role("USE_GROUP") or dest_env("KAFKA_USE_GROUP", dest, "true")
    cfg = {
        "dest": dest,
        "entity": entity,
        "action": action,
        "profile": profile,
        "bootstrap_servers": dest_env("KAFKA_BOOTSTRAP_SERVERS", dest, strict=True),
        "security_protocol": dest_env("KAFKA_SECURITY_PROTOCOL", dest, "SASL_SSL").upper(),
        "sasl_mechanism": dest_env("KAFKA_SASL_MECHANISM", dest, "PLAIN").upper(),
        "api_key": api_key,
        "api_secret": api_secret,
        "ssl_ca_location": dest_env("KAFKA_SSL_CA_LOCATION", dest, strict=True),
        "ssl_verify": dest_env("KAFKA_SSL_VERIFY", dest, "true").lower() not in ("false", "0", "no"),
        "topic": (role_env("TOPIC", dest, entity, action, profile) if profile
                  else role("TOPIC") or dest_env(topic_var, dest, topic_default)),
        "group_id": role("GROUP_ID") or dest_env(group_var, dest, group_default),
        "use_group": use_group.lower() not in ("false", "0", "no"),
        "offset_reset": dest_env("KAFKA_AUTO_OFFSET_RESET", dest, "earliest"),
    }
    dest_level = _prefix(dest) + "KAFKA_"
    missing = []
    if not cfg["bootstrap_servers"]:
        missing.append(dest_level + "BOOTSTRAP_SERVERS")
    if cfg["security_protocol"].startswith("SASL") and not (api_key and api_secret):
        if profile:
            scoped = _prefix(dest, profile, entity, action or "")
            missing.append(f"API key and secret for profile '{profile}' "
                           f"({scoped}API_KEY/{scoped}API_SECRET)")
        else:
            scoped = _prefix(dest, entity, action) if action else dest_level
            missing.append(f"API key and secret ({scoped}API_KEY/{scoped}API_SECRET, "
                           f"or {dest_level}API_KEY/{dest_level}API_SECRET)")
    if profile and not cfg["topic"]:
        missing.append(f"topic for profile '{profile}' "
                       f"({_prefix(dest, profile, entity, action or '')}TOPIC)")
    if missing:
        raise ValueError(f"Destination '{dest}': missing required settings in {env_file}: "
                         + "; ".join(missing))
    return cfg


def print_resolved_settings(cfg: dict, conf: dict) -> None:
    """Show the resolved settings (secrets masked) so env var mix-ups are visible.

    Shared by publishers and consumers (--debug).
    """
    key = cfg["api_key"]
    lines = [
        "[debug] resolved settings:",
        f"  dest={cfg['dest']} entity={cfg['entity']} action={cfg['action']}"
        f" profile={cfg['profile'] or '-'}",
        f"  topic={cfg['topic']}",
    ]
    if cfg["action"] == "consume":
        lines += [
            f"  use_group={cfg['use_group']} group.id={cfg['group_id']}"
            f"{'' if cfg['use_group'] else '  (ignored: partitions are assigned directly)'}",
            f"  auto.offset.reset={cfg['offset_reset']}",
        ]
    hosts = cfg["bootstrap_servers"].split(",")
    lines += [
        f"  security.protocol={conf['security.protocol']} "
        f"sasl.mechanisms={conf.get('sasl.mechanisms')}",
        f"  sasl.username={key[:8]}...{key[-4:]} (len {len(key)}) "
        f"password len={len(cfg['api_secret'])}",
        f"  ssl.ca.location={conf.get('ssl.ca.location')}",
        f"  bootstrap={hosts[0]} (+{len(hosts) - 1} more)",
    ]
    print("\n".join(lines), file=sys.stderr)


def add_profile_args(parser: argparse.ArgumentParser, action: str) -> None:
    """--profile and --debug, identical for publishers (action 'publish') and consumers."""
    parser.add_argument(
        "-p", "--profile", default=None, metavar="NAME",
        help=f"extra client identity: reads <DEST>_<NAME>_<ENTITY>_{action.upper()}_* "
             "(own API key/secret and topic, all required) instead of the base role")
    parser.add_argument(
        "--debug", action="store_true",
        help="print the resolved settings (secrets masked) before connecting")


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

    entity = "transaction"

    def __init__(self, cfg: dict, debug: bool = False):
        self.dest = cfg["dest"]
        self.topic = cfg["topic"]
        self._faker = Faker()
        self._sent = 0
        self._failed = 0
        conf = {
            **build_client_config(cfg),
            "acks": "all",
            "enable.idempotence": False,
        }
        if debug:
            print_resolved_settings(cfg, conf)
        self._producer = Producer(conf)

    @classmethod
    def from_env(cls, dest=None, debug: bool = False, profile=None) -> "TransactionPublisher":
        return cls(load_connection_config(ENV_FILE, dest, cls.entity, "publish", profile), debug)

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
    add_profile_args(parser, "publish")


def run_publish(args, parser, publisher_cls) -> int:
    """Publish args.count messages to every requested destination."""
    if args.count < 1:
        parser.error("--count must be >= 1")
    exit_code = 0
    for dest in args.dest or [None]:
        try:
            publisher = publisher_cls.from_env(dest, args.debug, args.profile)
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
