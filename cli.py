#!/usr/bin/env python3
import click
from commands import connectors_group, connector_group, config_group


@click.group()
def cli():
    """Kafka Connect Manager - CLI for managing Kafka connectors."""
    pass


cli.add_command(connectors_group)
cli.add_command(connector_group)
cli.add_command(config_group)


if __name__ == "__main__":
    cli()
