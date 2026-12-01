"""Consume customer records from the customer_data topic and print them.

Connection details come from the .env file. Optional overrides (each can be
prefixed with <DEST>_ for a specific destination): CUSTOMER_TOPIC
(default: customer_data), CUSTOMER_GROUP_ID (default: cus-consumer-group),
KAFKA_AUTO_OFFSET_RESET (default: earliest).

Usage:
    python customer_consumer.py                     # runs until Ctrl+C
    python customer_consumer.py --max-messages 5
    python customer_consumer.py --timeout 30
    python customer_consumer.py --dest gateway
"""

import argparse
import sys

from transaction_consumer import TransactionConsumer, add_consume_args, run_consume
from transaction_publisher import dest_env, load_connection_config

DEFAULT_CUSTOMER_TOPIC = "customer_data"
DEFAULT_CUSTOMER_GROUP = "cus-consumer-group"


def build_customer_consumer(dest=None) -> TransactionConsumer:
    cfg = load_connection_config(dest=dest)
    d = cfg["dest"]
    return TransactionConsumer(
        cfg,
        topic=dest_env("CUSTOMER_TOPIC", d, DEFAULT_CUSTOMER_TOPIC),
        group_id=dest_env("CUSTOMER_GROUP_ID", d, DEFAULT_CUSTOMER_GROUP),
        auto_offset_reset=dest_env("KAFKA_AUTO_OFFSET_RESET", d, "earliest"),
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Consume and print customer messages.")
    add_consume_args(parser)
    return run_consume(parser.parse_args(), build_customer_consumer)


if __name__ == "__main__":
    sys.exit(main())
