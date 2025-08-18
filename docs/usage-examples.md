# Usage Examples

## Single topic, zero-lag gate
```
kafka-drain-checker \
  --bootstrap-server PLAINTEXT://localhost:9092 \
  --topic my-topic --group my-group \
  --max-lag 0 --stable-seconds 30
```

# Multiple topics and strict age gate

```
kafka-drain-checker \
  --bootstrap-server SASL_SSL://broker:9093 \
  --topic orders,events --group consumers \
  --max-lag 5 --max-age-seconds 10 --stable-seconds 60

```

## `scripts/run_example.sh`

```
#!/usr/bin/env bash
set -euo pipefail

python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

python -m kafka_drain_checker.cli \
  --bootstrap-server ${KAFKA_BOOTSTRAP:-PLAINTEXT://localhost:9092} \
  --topic ${TOPIC:-test} \
  --group ${GROUP:-test-group} \
  --max-lag ${MAX_LAG:-0} \
  --stable-seconds ${STABLE_SECONDS:-30}
```




