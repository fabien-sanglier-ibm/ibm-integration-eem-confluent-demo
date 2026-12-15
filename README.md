# eem-demo-confluent-saas

Demo of IBM Event Endpoint Management (EEM) in front of a Confluent Cloud (SaaS) Kafka
cluster. Python test clients publish and consume synthetic `customer_data` and
`transaction` events, either directly against Confluent Cloud or through an IBM Event
Gateway that exposes the same topics.

```
python clients ──► Confluent Cloud cluster          (--dest default)
python clients ──► Event Gateway (OpenShift) ──► Confluent Cloud   (--dest gateway)
```

## Layout

| Path | Purpose |
|------|---------|
| [`app_code/`](app_code/) | Python publishers and consumers |
| [`app_code/.env.example`](app_code/.env.example) | Template for connection settings, one block per destination |
| [`app_code/resources/banking-transactions.json`](app_code/resources/banking-transactions.json) | ShadowTraffic generator config / reference for the transaction record shape (credentials are placeholders) |
| [`topics_schemas/`](topics_schemas/) | Sample records and Avro schemas for `customer_data` and `transaction` (see below which one to use) |
| `infra-event-gateway/` | `EventGateway` custom resource for OpenShift. Git-ignored locally because it contains the manager API key |

## Prerequisites in Confluent Cloud

- Topics `transaction` and `customer_data` must already exist.
- The API key needs write access on the topic to produce.
- To consume, it needs read access on the topic and on the consumer group
  (`transaction-consumer-group` or `cus-consumer-group`).
  Missing group access gives `GROUP_AUTHORIZATION_FAILED`.

## Schemas for Event Endpoint Management

The publishers write **plain JSON text** to Kafka (no Avro binary, no Schema Registry). To
describe that data in EEM, use the schemas in `topics_schemas/` ending in `_avro_required.json`
and choose the message format **Avro encoded JSON**:

- [`customer_data_schema_avro_required.json`](topics_schemas/customer_data_schema_avro_required.json)
- [`transaction_schema_avro_required.json`](topics_schemas/transaction_schema_avro_required.json)

Do not use **Avro encoded binary**: the stored messages are not binary. Do not use the
`_simpler` / `_avro` / `_strings` variants either. Avro's JSON encoding writes a nullable
field (`["null","string"]`) as `{"string": "value"}`, so those schemas cannot decode the
plain JSON the publishers send, and the gateway returns messages with empty values. The
`_avro_required` schemas have no nullable fields, which makes the same plain JSON valid.

## Set up

All commands run from `app_code/`.

```
cd app_code
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env        # then fill in the values; never commit .env
```

## Destinations (raw Confluent cluster vs. event gateway)

Every script takes `--dest NAME` to choose the target cluster.

- `default` (or no `--dest`): plain `KAFKA_*` variables, i.e. the raw Confluent cluster.
- any other name, e.g. `gateway`: `GATEWAY_KAFKA_*` variables (NAME upper-cased).
  Bootstrap, credentials, security protocol, SASL mechanism, CA file and TLS verify are
  **never** inherited from the default destination. Topic and group names fall back to the
  plain variables unless overridden (`GATEWAY_KAFKA_TOPIC`, `GATEWAY_CUSTOMER_TOPIC`, ...).
- `KAFKA_DEST=gateway` in `.env` changes the destination used when `--dest` is omitted.
- You can define as many destinations as you like (`FOO_KAFKA_*` -> `--dest foo`).

Per-destination settings: `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_SECURITY_PROTOCOL`
(default `SASL_SSL`), `KAFKA_SASL_MECHANISM` (default `PLAIN`), `KAFKA_API_KEY`,
`KAFKA_API_SECRET`, `KAFKA_SSL_CA_LOCATION`, `KAFKA_SSL_VERIFY` (default `true`),
`KAFKA_TOPIC`, `KAFKA_GROUP_ID`, `KAFKA_USE_GROUP` (default `true`),
`KAFKA_AUTO_OFFSET_RESET`, `CUSTOMER_TOPIC`, `CUSTOMER_GROUP_ID`.

### Event gateway: consume only, no consumer group

Gateway virtual topics are read-only (publishing returns `TOPIC_AUTHORIZATION_FAILED`), and
the gateway credentials may not be allowed to use consumer groups (`GROUP_AUTHORIZATION_FAILED`).
Set `GATEWAY_KAFKA_USE_GROUP=false` and the consumers read all partitions directly instead of
joining a group. Offsets are not committed, so every run starts at `KAFKA_AUTO_OFFSET_RESET`
(`earliest` = from the beginning of the topic). Publish through the raw cluster
(`--dest default`) and consume through the gateway (`--dest gateway`).

### Per-role settings and several consumers

Each of the four roles (transaction/customer x publish/consume) can have its own API key,
secret, topic and group. For the gateway the variables are
`GATEWAY_<TRANSACTION|CUSTOMER>_<PUBLISH|CONSUME>_<API_KEY|API_SECRET|TOPIC|GROUP_ID|USE_GROUP>`.
Credentials always come as a pair, and a gateway role never falls back to the Confluent key.

To run several clients of the same data, each with its own credentials and/or topic, do not
copy the code. Add a **profile** (any name) and select it with `--profile`. It works the same
way for all four scripts; the variable is `GATEWAY_<PROFILE>_<ENTITY>_<ACTION>_<SETTING>`:

```
# .env: only what differs. Bootstrap, CA and TLS settings are shared from GATEWAY_KAFKA_*
GATEWAY_PARTNERA_CUSTOMER_CONSUME_API_KEY=app-aaaa
GATEWAY_PARTNERA_CUSTOMER_CONSUME_API_SECRET=...
GATEWAY_PARTNERA_CUSTOMER_CONSUME_TOPIC=ConfluentSaaSDemo_vCustomer_partnerA   # required
GATEWAY_PARTNERA_CUSTOMER_CONSUME_GROUP_ID=partnerA-cus      # optional

# the same pattern for the other roles
GATEWAY_PARTNERA_CUSTOMER_PUBLISH_API_KEY=...        # customer_publisher.py
GATEWAY_PARTNERA_TRANSACTION_CONSUME_API_KEY=...     # transaction_consumer.py
GATEWAY_PARTNERA_TRANSACTION_PUBLISH_API_KEY=...     # transaction_publisher.py
```

```
python customer_consumer.py    --dest gateway --profile partnerA
python customer_publisher.py   --dest gateway --profile partnerA -n 5
python transaction_consumer.py --dest gateway --profile partnerB     # run in another terminal
python customer_consumer.py    --dest gateway --profile partnerA --debug   # show resolved settings
```

A profile takes its API key, secret **and topic** only from its own variables; nothing is
inherited from the base role, so a profile can never run with another client's credentials or
read another client's topic. A missing key, secret or topic is an error that names the variable
to set. For consumers, group id and `USE_GROUP` still fall back to the base role, then the
destination-level values (set `..._GROUP_ID` per profile if two clients must not share a
consumer group). `--debug` prints the resolved topic, group, user name (masked) and CA file; it
works on publishers and consumers alike. With several `--dest` on a publisher, `--profile`
applies to every destination, so each of them needs that profile's variables.

### Event gateway TLS certificate

The gateway uses a self-signed CA. Save its PEM certificate (the
`-----BEGIN CERTIFICATE-----` ... `-----END CERTIFICATE-----` block from the
`.properties` file that Event Endpoint Management generates) to a file and point to it:

```
GATEWAY_KAFKA_SSL_CA_LOCATION=certs/gateway-ca.pem
```

Relative paths are resolved from where you run the script (`app_code/`). `certs/`,
`.credentials.properties` and any `*.properties` file are git-ignored.

## Transactions (topic `transaction`, group `transaction-consumer-group`)

```
python transaction_publisher.py            # publish 100 messages
python transaction_publisher.py -n 250     # publish 250 messages
python transaction_consumer.py --max-messages 5

# Pick a destination
python transaction_publisher.py -n 5 --dest gateway
python transaction_consumer.py --dest gateway --max-messages 5

# Publish the same count to several destinations (each gets its own distinct messages)
python transaction_publisher.py -n 5 --dest default --dest gateway
```

## Customers (topic `customer_data`, group `cus-consumer-group`)

```
python customer_publisher.py               # publish 100 messages
python customer_publisher.py -n 5          # publish 5 messages
python customer_consumer.py --max-messages 5
python customer_publisher.py -n 5 --dest default --dest gateway
python customer_consumer.py --dest gateway --max-messages 5
```

## Consumer options

- `--max-messages N` stops after N messages.
- `--timeout S` stops after S seconds with no new message.
- Ctrl+C stops at any time.

## Notes

- All customer data is synthetic (fake SSNs, phones, emails).
- A consumer group remembers its offsets. To re-read old messages, use a new group ID
  (and grant the key access to it).
- Never commit credentials. [`.gitignore`](.gitignore) excludes `.env`, `license.env` and
  `app_code/notes.txt`; only `.env.example` is tracked.
