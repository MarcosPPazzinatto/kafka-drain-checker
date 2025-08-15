# Kafka Drain Checker

Kafka Drain Checker is a CLI tool designed to help engineering teams monitor and validate Kafka topic draining during cluster migrations or maintenance windows.  
It ensures that no messages are lost and that all partitions are fully consumed before performing a cutover, minimizing downtime and risks.

## Features

- Monitors consumer group lag in real-time
- Supports dry-run mode to simulate drain checks
- Configurable thresholds for safe cutovers
- Exports metrics in JSON or Prometheus format
- Works with multiple clusters and authentication methods

## Use Cases

- Migrating Kafka workloads between clusters (e.g., AWS EKS to GCP GKE)
- Draining topics before decommissioning brokers
- Performing zero-downtime maintenance on Kafka infrastructure

## Installation

Clone the repository:
```
git clone https://github.com/your-org/kafka-drain-checker.git
cd kafka-drain-checker
```
Install dependencies:
```
pip install -r requirements.txt
```

## Usage

Run a basic check:

```
python drain_checker.py --bootstrap-server kafka.example.com:9092 \
                        --group my-consumer-group \
                        --topic my-topic

```
Dry-run mode:

```
python drain_checker.py --bootstrap-server kafka.example.com:9092 \
                        --group my-consumer-group \
                        --topic my-topic \
                        --dry-run

```
Export metrics:
```
python drain_checker.py --bootstrap-server kafka.example.com:9092 \
                        --group my-consumer-group \
                        --topic my-topic \
                        --export prometheus

```

## Configuration

Environment variables:

- KAFKA_BROKER – Bootstrap server address
- KAFKA_USER – Username (if SASL enabled)
- KAFKA_PASSWORD – Password (if SASL enabled)


## Contributing

Contributions are welcome! Please open an issue or submit a pull request.

## License

This project is licensed under the MIT License.









