import click
from services.config_manager import KafkaConfigManager


@click.group(name="config")
def config_group() -> None:
    """Commands to manage all configurations."""
    pass


@click.command(name="load")
@click.argument("environment")
@click.argument("variant")
def load(environment: str, variant: str) -> None:
    """
    Loads an existing Kafka config and prints it.

    Example:
        python cli.py config load stg my-variant
    """
    cfg_manager = KafkaConfigManager(environment, variant)
    try:
        config = cfg_manager.load_config()
        click.echo(click.style("Loaded config:", fg="green"))
        click.echo(config)
    except FileNotFoundError as e:
        click.echo(click.style(str(e), fg="red"), err=True)


config_group.add_command(load)
