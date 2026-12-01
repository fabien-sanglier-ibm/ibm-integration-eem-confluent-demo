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
| [`app_code/`](app_code/) | Python publishers and consumers (see [`how2run.md`](app_code/how2run.md)) |
| [`app_code/.env.example`](app_code/.env.example) | Template for connection settings, one block per destination |
| [`schemas/`](schemas/) | Sample records and Avro schemas for `customer_data` and `transaction` |
| [`ocp/egw-confluent-saas.yaml`](ocp/egw-confluent-saas.yaml) | `EventGateway` custom resource (and manager API key secret) for OpenShift |

## Quick start

```
cd app_code
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env        # then fill in the values

python transaction_publisher.py -n 5                       # raw Confluent cluster
python transaction_consumer.py --max-messages 5
python customer_publisher.py -n 5 --dest gateway           # via the event gateway
python customer_consumer.py --dest gateway --max-messages 5
python transaction_publisher.py -n 5 --dest default --dest gateway   # both
```

Every script accepts `--dest NAME`. `default` uses the `KAFKA_*` variables; any other name
(e.g. `gateway`) uses `GATEWAY_KAFKA_*`. Connection settings are never inherited between
destinations. Full details, prerequisites and consumer options are in
[`app_code/how2run.md`](app_code/how2run.md).

## Notes

- All customer data is synthetic (fake SSNs, phones, emails).
- Never commit credentials. [`.gitignore`](.gitignore) excludes `.env`, `license.env` and
  `app_code/notes.txt`; only `.env.example` is tracked.
