"""Publish generated (fake) customer records to the customer_data topic.

Connection details come from the .env file. Topic: CUSTOMER_TOPIC (default
customer_data), or <DEST>_CUSTOMER_PUBLISH_TOPIC for one destination. Credentials can
be given per role with <DEST>_CUSTOMER_PUBLISH_API_KEY / _API_SECRET. Use --profile NAME
for an extra identity (<DEST>_<NAME>_CUSTOMER_PUBLISH_*, see README.md).
All PII is synthetic: SSNs use the never-issued 9xx area range, phones use the
fictional 555-01xx range, emails use example.com.

Usage:
    python customer_publisher.py           # publishes 100 messages
    python customer_publisher.py -n 250    # publishes 250 messages
    python customer_publisher.py --dest confluent --dest gateway
"""

import argparse
import random
import re
import string
import sys
from datetime import datetime, timezone

from transaction_publisher import TransactionPublisher, add_publish_args, run_publish


class CustomerPublisher(TransactionPublisher):
    """Publishes flat customer records keyed by customerId."""

    entity = "customer"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._used_ids: set[str] = set()

    def generate_record(self) -> dict:
        f = self._faker
        first, last = f.first_name(), f.last_name()
        now = datetime.now(timezone.utc)
        ts = now.strftime("%Y-%m-%dT%H:%M:%S.") + f"{now.microsecond // 1000:03d}Z"
        return {
            "customerId": self._new_customer_id(),
            "firstName": first,
            "middleName": random.choice(string.ascii_uppercase),
            "lastName": last,
            "dateOfBirth": f.date_of_birth(minimum_age=18, maximum_age=90).isoformat(),
            "gender": random.choice(["MALE", "FEMALE", "NON_BINARY"]),
            "ssn": f"9{random.randint(0, 99):02d}-{random.randint(1, 99):02d}-{random.randint(1, 9999):04d}",
            "email": f"{re.sub('[^a-z]', '', first.lower())}.{re.sub('[^a-z]', '', last.lower())}@example.com",
            "mobilePhone": f"+1-{random.randint(201, 989)}-555-01{random.randint(0, 99):02d}",
            "homePhone": f"+1-{random.randint(201, 989)}-555-01{random.randint(0, 99):02d}",
            "addressLine1": f.street_address(),
            "addressLine2": f"Apt {random.randint(1, 40)}{random.choice('ABCD')}",
            "city": f.city(),
            "state": f.state_abbr(),
            "postalCode": f.postcode(),
            "country": "US",
            "employmentStatus": random.choice(
                ["EMPLOYED", "SELF_EMPLOYED", "UNEMPLOYED", "RETIRED", "STUDENT"]),
            "employer": f.company(),
            "annualIncome": random.randrange(25000, 250001, 1000),
            "kycStatus": random.choices(["VERIFIED", "PENDING", "REJECTED"], [85, 12, 3])[0],
            "customerSince": f.date_between(start_date="-15y", end_date="-30d").isoformat(),
            "segment": random.choice(["RETAIL", "PRIVATE", "SMALL_BUSINESS"]),
            "preferredContact": random.choice(["EMAIL", "PHONE", "SMS"]),
            "marketingOptIn": random.choice([True, False]),
            "createdAt": ts,
            "updatedAt": ts,
        }

    def _new_customer_id(self) -> str:
        """CUST-<6 digits>, unique within this run."""
        while True:
            cid = f"CUST-{random.randint(100000, 999999)}"
            if cid not in self._used_ids:
                self._used_ids.add(cid)
                return cid

    def key_for(self, record: dict) -> str:
        return record["customerId"]


def main() -> int:
    parser = argparse.ArgumentParser(description="Publish customer messages to Kafka.")
    add_publish_args(parser)
    return run_publish(parser.parse_args(), parser, CustomerPublisher)


if __name__ == "__main__":
    sys.exit(main())
