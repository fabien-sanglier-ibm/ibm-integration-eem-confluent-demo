"""Consume customer records from the customer_data topic and print them.

Connection details come from the .env file. Topic: CUSTOMER_TOPIC (default customer_data),
group: CUSTOMER_GROUP_ID (default cus-consumer-group). Any of these, and the API
key/secret, can be set for one role with <DEST>_CUSTOMER_CONSUME_* (see README.md).

Usage:
    python customer_consumer.py                     # runs until Ctrl+C
    python customer_consumer.py --max-messages 5
    python customer_consumer.py --timeout 30
    python customer_consumer.py --dest gateway
"""

import argparse
import sys

from transaction_consumer import TransactionConsumer, add_consume_args, run_consume


class CustomerConsumer(TransactionConsumer):
    """Consumes the customer topic (same behaviour as the transaction consumer)."""

    entity = "customer"


def main() -> int:
    parser = argparse.ArgumentParser(description="Consume and print customer messages.")
    add_consume_args(parser)
    return run_consume(parser.parse_args(), CustomerConsumer.from_env)


if __name__ == "__main__":
    sys.exit(main())
