from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List

# External deps are intentionally abstracted so unit tests can mock this interface.
try:
    from confluent_kafka.admin import AdminClient
    from confluent_kafka import Consumer, TopicPartition
except Exception:  # pragma: no cover - allows docs builds without librdkafka
    AdminClient = object  # type: ignore
    Consumer = object  # type: ignore
    TopicPartition = object  # type: ignore


@dataclass
class TopicStats:
    partitions: int
    total_lag: int
    oldest_age_seconds: int
    pass_gate: bool


@dataclass
class GateResult:
    pass_all: bool
    topic_stats: Dict[str, TopicStats]


class DrainChecker:
    def __init__(
        self,
        bootstrap: str,
        topics: List[str],
        group: str,
        security_protocol: str = "PLAINTEXT",
        sasl_username: str | None = None,
        sasl_password: str | None = None,
        sasl_mechanism: str = "PLAIN",
        export: str = "none",
        export_port: int = 9109,
        dry_run: bool = False,
    ) -> None:
        self.bootstrap = bootstrap
        self.topics = topics
        self.group = group
        self.export = export
        self.export_port = export_port
        self.dry_run = dry_run

        self.conf = {
            "bootstrap.servers": bootstrap,
            "security.protocol": security_protocol,
            "sasl.username": sasl_username,
            "sasl.password": sasl_password,
            "sasl.mechanism": sasl_mechanism,
            "group.id": group,
            "enable.auto.commit": False,
        }

        # Lazy init clients to allow unit testing without Kafka
        self._admin = None
        self._consumer = None

    def _admin_client(self):
        if self._admin is None:
            self._admin = AdminClient({k: v for k, v in self.conf.items() if v is not None})
        return self._admin

    def _consumer_client(self):
        if self._consumer is None:
            self._consumer = Consumer({k: v for k, v in self.conf.items() if v is not None})
        return self._consumer

    def _end_offsets(self, topic: str) -> Dict[int, int]:
        consumer = self._consumer_client()
        md = consumer.list_topics(topic, timeout=10)
        partitions = [p.id for p in md.topics[topic].partitions.values()]
        tps = [TopicPartition(topic, p) for p in partitions]
        end_offsets = consumer.get_watermark_offsets
        # Using position API would require assignment; this approach uses low/high watermarks per partition
        result: Dict[int, int] = {}
        for tp in tps:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            result[tp.partition] = high
        return result

    def _committed_offsets(self, topic: str) -> Dict[int, int]:
        consumer = self._consumer_client()
        md = consumer.list_topics(topic, timeout=10)
        partitions = [p.id for p in md.topics[topic].partitions.values()]
        tps = [TopicPartition(topic, p) for p in partitions]
        committed = consumer.committed(tps, timeout=10)
        return {tp.partition: tp.offset for tp in committed}

    def evaluate_gates(self, max_lag: int, max_age_seconds: int) -> GateResult:
        topic_stats: Dict[str, TopicStats] = {}

        for topic in self.topics:
            end_offsets = self._end_offsets(topic)
            committed = self._committed_offsets(topic)

            total_lag = 0
            for p, end in end_offsets.items():
                lag = max(0, end - committed.get(p, -1))
                total_lag += lag

            # Age estimation: placeholder 0 until timestamp lookup is added.
            oldest_age = 0

            pass_gate = (total_lag <= max_lag) and (oldest_age <= max_age_seconds)
            topic_stats[topic] = TopicStats(
                partitions=len(end_offsets), total_lag=total_lag, oldest_age_seconds=oldest_age, pass_gate=pass_gate
            )

        pass_all = all(s.pass_gate for s in topic_stats.values()) if topic_stats else False
        return GateResult(pass_all=pass_all, topic_stats=topic_stats)
