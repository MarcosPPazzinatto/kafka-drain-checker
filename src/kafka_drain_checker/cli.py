from __future__ import annotations

import sys
import time
from typing import List

import click
from rich.console import Console
from rich.table import Table

from .checker import DrainChecker, GateResult

console = Console()


def comma_split(ctx, param, value) -> List[str]:
    if not value:
        return []
    return [v.strip() for v in value.split(",") if v.strip()]


@click.command(name="kafka-drain-checker")
@click.option("--bootstrap-server", required=False, envvar="KAFKA_BOOTSTRAP")
@click.option("--topic", callback=comma_split, required=True, help="Comma-separated list of topics")
@click.option("--group", required=True, help="Consumer group ID")
@click.option("--max-lag", default=0, show_default=True, type=int)
@click.option("--max-age-seconds", default=30, show_default=True, type=int)
@click.option("--stable-seconds", default=30, show_default=True, type=int)
@click.option("--poll-interval", default=5, show_default=True, type=int)
@click.option("--dry-run", is_flag=True, help="Do not change anything, just evaluate gates")
@click.option("--export", type=click.Choice(["none", "json", "prometheus"]), default="none", show_default=True)
@click.option("--export-port", type=int, default=9109, show_default=True)
@click.option("--sasl-username", envvar="KAFKA_SASL_USERNAME")
@click.option("--sasl-password", envvar="KAFKA_SASL_PASSWORD")
@click.option("--sasl-mechanism", envvar="KAFKA_SASL_MECHANISM", default="PLAIN")
@click.option("--security-protocol", envvar="KAFKA_SECURITY_PROTOCOL", default="PLAINTEXT")
@click.version_option()
def main(
    bootstrap_server: str | None,
    topic: List[str],
    group: str,
    max_lag: int,
    max_age_seconds: int,
    stable_seconds: int,
    poll_interval: int,
    dry_run: bool,
    export: str,
    export_port: int,
    sasl_username: str | None,
    sasl_password: str | None,
    sasl_mechanism: str,
    security_protocol: str,
) -> None:
    """CLI entrypoint for kafka-drain-checker."""

    if not bootstrap_server:
        console.print("[red]--bootstrap-server or KAFKA_BOOTSTRAP is required[/red]")
        sys.exit(2)

    checker = DrainChecker(
        bootstrap=bootstrap_server,
        topics=topic,
        group=group,
        security_protocol=security_protocol,
        sasl_username=sasl_username,
        sasl_password=sasl_password,
        sasl_mechanism=sasl_mechanism,
        export=export,
        export_port=export_port,
        dry_run=dry_run,
    )

    console.print(f"Evaluating gates: max_lag<={max_lag}, max_age<={max_age_seconds}s, stable={stable_seconds}s")

    start_ok = None
    while True:
        result: GateResult = checker.evaluate_gates(max_lag=max_lag, max_age_seconds=max_age_seconds)

        table = Table(title="Kafka Drain Status")
        table.add_column("Topic")
        table.add_column("Partitions")
        table.add_column("Total Lag")
        table.add_column("Oldest Age (s)")
        table.add_column("Pass")

        for topic_name, s in result.topic_stats.items():
            table.add_row(topic_name, str(s.partitions), str(s.total_lag), str(s.oldest_age_seconds), str(s.pass_gate))

        console.print(table)

        if result.pass_all:
            if start_ok is None:
                start_ok = time.time()
            if time.time() - start_ok >= stable_seconds:
                console.print("[green]All gates satisfied and stable. Safe to cut over.[/green]")
                sys.exit(0)
        else:
            start_ok = None

        time.sleep(poll_interval)


if __name__ == "__main__":
    main()
