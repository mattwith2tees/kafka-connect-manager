import os
import click
import subprocess
import time
import json
import requests
from typing import Any, Dict
from services.config_manager import KafkaConfigManager
from services.kafka_connect import KafkaConnectManager

KAFKA_CONNECT_URL = os.getenv("KAFKA_CONNECT_URL", "http://localhost:8083")
ENVIRONMENT = os.getenv("APP_ENV", "local")
APP_VARIANT = os.getenv("APP_VARIANT", "default")


def wait_for_kafka(max_retries: int = 30, delay: int = 5) -> bool:
    """
    Waits for Kafka Connect to be available at the provided URL.
    """
    for attempt in range(1, max_retries + 1):
        try:
            response = requests.get(f"{KAFKA_CONNECT_URL}/connectors", timeout=3)
            print("Status:", response.status_code)
            if response.status_code == 200:
                click.echo(click.style("Kafka Connect is ready!", fg="green"))
                return True
        except requests.exceptions.RequestException as e:
            print("Request error:", e)
            click.echo(f"Waiting for Kafka Connect ... ({attempt}/{max_retries})")
        time.sleep(delay)

    click.echo(click.style("Kafka Connect is not responding after multiple attempts.", fg="red"))
    return False


@click.group(name="connectors")
def connectors_group() -> None:
    """Commands to manage Kafka connectors."""
    pass


@click.group(name="connector")
def connector_group() -> None:
    """Commands to manage individual Kafka connectors."""
    pass


@connectors_group.command(name="list")
def list_connectors():
    """List all deployed connectors."""
    try:
        response = requests.get(f"{KAFKA_CONNECT_URL}/connectors")
        response.raise_for_status()
        connectors = response.json()
        click.echo("\n".join(connectors) if connectors else "No connectors found.")
    except requests.RequestException as e:
        click.echo(f"Error listing connectors: {e}")


@connectors_group.command(name="status")
@click.option("--failed-only", is_flag=True, help="Show only failed/unhealthy connectors")
def connectors_status(failed_only: bool):
    """Show status of all connectors."""
    connect_manager = KafkaConnectManager(KAFKA_CONNECT_URL)
    connector_names = connect_manager.list_connectors()

    if not connector_names:
        click.echo("No connectors found.")
        return

    click.echo(f"\n{'CONNECTOR':<60} {'STATE':<15} {'TASKS':<15}")
    click.echo("-" * 90)

    healthy_count = 0
    for name in connector_names:
        status = connect_manager.get_connector_status(name)
        if not status:
            continue

        connector_state = status.get("connector", {}).get("state", "UNKNOWN")
        tasks = status.get("tasks", [])
        running_tasks = sum(1 for t in tasks if t.get("state") == "RUNNING")
        failed_tasks = [t for t in tasks if t.get("state") == "FAILED"]

        is_healthy = connector_state == "RUNNING" and len(failed_tasks) == 0

        if failed_only and is_healthy:
            continue

        if is_healthy:
            healthy_count += 1

        color = "green" if is_healthy else "red"
        task_summary = f"{running_tasks}/{len(tasks)} running"

        click.echo(
            f"{name:<60} " f"{click.style(connector_state, fg=color):<15} " f"{task_summary:<15}"
        )

        for task in failed_tasks:
            trace = task.get("trace", "No trace available")
            error_msg = trace.split("\n")[0][:70] if trace else "Unknown error"
            click.echo(click.style(f"  └─ Task {task['id']}: {error_msg}", fg="red"))

    if not failed_only:
        click.echo(f"\n{healthy_count}/{len(connector_names)} connectors healthy")


def _normalize_config(config: Dict[str, Any]) -> Dict[str, str]:
    """Normalize config values to strings for comparison."""
    return {k: str(v) for k, v in config.items()}


def _get_config_diff(target: Dict[str, Any], actual: Dict[str, Any]) -> Dict[str, tuple]:
    """
    Compare target config against actual deployed config.
    Returns dict of {key: (target_value, actual_value)} for differing keys.
    """
    ignore_keys = {"name"}

    target_normalized = _normalize_config(target)
    actual_normalized = _normalize_config(actual)

    diff = {}
    all_keys = (set(target_normalized.keys()) | set(actual_normalized.keys())) - ignore_keys

    for key in all_keys:
        target_val = target_normalized.get(key)
        actual_val = actual_normalized.get(key)
        if target_val != actual_val:
            diff[key] = (target_val, actual_val)

    return diff


@connectors_group.command(name="sync")
@click.option("--dry-run", is_flag=True, help="Preview what would change without applying")
@click.option("--yes", "-y", is_flag=True, help="Skip confirmation prompt")
@click.option("--local", is_flag=True, help="Run Kafka Connect locally using Docker Compose")
@click.option(
    "--prune/--no-prune",
    default=False,
    help="Delete connectors not in config (default: no-prune)",
)
def sync(
    dry_run: bool,
    yes: bool,
    local: bool,
    prune: bool,
) -> None:
    """
    Synchronize deployed connectors with config. Analogous to `terraform apply`.

    Compares target state (config) against actual state (deployed) and:
    - Creates connectors that exist in config but not deployed
    - Updates connectors with config drift (in-place, no downtime)
    - Optionally deletes connectors not in config (--prune)

    Examples:
        connectors sync              # Create new, update changed
        connectors sync --prune      # Also delete orphaned connectors
        connectors sync --dry-run    # Preview changes without applying
    """

    if local:
        click.echo(click.style("Starting local Kafka Connect with Docker Compose...", fg="green"))
        subprocess.run(["docker-compose", "up", "-d"], check=True)

        click.echo("Waiting for Kafka Connect to be available...")

        if not wait_for_kafka():
            return

        click.echo(click.style(f"Using local Kafka Connect at {KAFKA_CONNECT_URL}", fg="green"))

    cfg_manager = KafkaConfigManager(ENVIRONMENT, APP_VARIANT)
    connect_manager = KafkaConnectManager(KAFKA_CONNECT_URL)

    try:
        connector_definitions = cfg_manager.load_config()
    except FileNotFoundError as e:
        click.echo(click.style(str(e), fg="red"))
        return

    if not connector_definitions:
        click.echo(
            click.style(
                f"No connectors defined for {ENVIRONMENT}/{APP_VARIANT}. Skipping.", fg="yellow"
            )
        )
        return

    env_vars = cfg_manager.load_env_vars()

    target_connectors = {}
    for connector in connector_definitions:
        rendered = cfg_manager.render_connector_config(connector, env_vars)
        target_connectors[rendered["name"]] = rendered["config"]

    actual_connector_names = set(connect_manager.list_connectors())

    target_names = set(target_connectors.keys())

    to_create = [name for name in target_names if name not in actual_connector_names]
    to_delete = (
        [name for name in actual_connector_names if name not in target_names] if prune else []
    )

    to_update = []
    for name in target_names & actual_connector_names:
        actual_config = connect_manager.get_connector_config(name)
        target_config = target_connectors[name]
        diff = _get_config_diff(target_config, actual_config)
        if diff:
            to_update.append((name, target_config, diff))

    unchanged_count = len(target_names & actual_connector_names) - len(to_update)

    click.echo(f"\nConnector Sync: {ENVIRONMENT}/{APP_VARIANT}")
    click.echo("=" * 60)
    click.echo(f"Found {len(target_connectors)} connector(s) in config.")
    click.echo(f"Found {len(actual_connector_names)} connector(s) deployed.")
    click.echo("")

    if to_create:
        click.echo(click.style(f"To create ({len(to_create)}):", fg="green"))
        for name in to_create:
            click.echo(click.style(f"  + {name}", fg="green"))

    if to_update:
        click.echo(click.style(f"\nTo update ({len(to_update)}):", fg="yellow"))
        for name, _, diff in to_update:
            click.echo(click.style(f"  ~ {name}", fg="yellow"))
            for key, (target_val, actual_val) in diff.items():
                click.echo(f"      {key}: {actual_val} → {target_val}")

    if to_delete:
        click.echo(click.style(f"\nTo delete ({len(to_delete)}):", fg="red"))
        for name in to_delete:
            click.echo(click.style(f"  - {name}", fg="red"))

    if unchanged_count > 0:
        click.echo(f"\nUnchanged: {unchanged_count} connector(s)")

    click.echo("")
    click.echo(
        f"Plan: {len(to_create)} to add, {len(to_update)} to change, {len(to_delete)} to destroy."
    )

    if not to_create and not to_update and not to_delete:
        click.echo(click.style("\nNo changes. Config matches deployed state.", fg="green"))
        return

    if dry_run:
        click.echo(click.style("\n[DRY-RUN] No changes applied.", fg="yellow"))
        return

    if not yes:
        click.echo("")
        if not click.confirm("Apply these changes?"):
            click.echo("Aborted.")
            return

    click.echo("\nApplying changes...")

    created, updated, deleted = 0, 0, 0

    for name in to_create:
        click.echo(f"Creating {name}...", nl=False)
        config = {"name": name, "config": target_connectors[name]}
        if connect_manager.deploy_connector(name, config):
            created += 1

    for name, target_config, _ in to_update:
        click.echo(f"Updating {name}...", nl=False)
        if connect_manager.update_connector_config(name, target_config):
            updated += 1

    for name in to_delete:
        click.echo(f"Deleting {name}...", nl=False)
        if connect_manager.delete_connector(name):
            click.echo(click.style(" ✓", fg="green"))
            deleted += 1
        else:
            click.echo(click.style(" ✗", fg="red"))

    click.echo(f"\nApplied: {created} created, {updated} updated, {deleted} deleted.")


@connectors_group.command(name="restart")
@click.option("--all-failed", is_flag=True, help="Restart all failed connectors and tasks")
@click.option("--dry-run", is_flag=True, help="Show what would be restarted without doing it")
def restart_failed(all_failed: bool, dry_run: bool):
    """Restart failed connectors and tasks."""
    if not all_failed:
        click.echo("Use --all-failed to restart all failed connectors/tasks")
        click.echo("Or use 'connector restart --name <name>' for a specific connector")
        return

    connect_manager = KafkaConnectManager(KAFKA_CONNECT_URL)
    connector_names = connect_manager.list_connectors()

    if not connector_names:
        click.echo("No connectors found.")
        return

    restarted_any = False
    for name in connector_names:
        status = connect_manager.get_connector_status(name)
        if not status:
            continue

        connector_state = status.get("connector", {}).get("state", "UNKNOWN")
        tasks = status.get("tasks", [])
        failed_tasks = [t for t in tasks if t.get("state") == "FAILED"]

        if connector_state == "FAILED":
            restarted_any = True
            if dry_run:
                click.echo(f"[DRY-RUN] Would restart connector: {name}")
            else:
                click.echo(f"Restarting connector: {name}...", nl=False)
                if connect_manager.restart_connector(name):
                    click.echo(click.style(" ✓", fg="green"))
                else:
                    click.echo(click.style(" ✗", fg="red"))

        for task in failed_tasks:
            task_id = task["id"]
            restarted_any = True
            if dry_run:
                click.echo(f"[DRY-RUN] Would restart task {task_id} of {name}")
            else:
                click.echo(f"Restarting task {task_id} of {name}...", nl=False)
                if connect_manager.restart_task(name, task_id):
                    click.echo(click.style(" ✓", fg="green"))
                else:
                    click.echo(click.style(" ✗", fg="red"))

    if not restarted_any:
        click.echo(click.style("All connectors are healthy! Nothing to restart.", fg="green"))


@connector_group.command(name="status")
@click.option("--name", required=True, help="Name of the connector.")
def status(name: str):
    """Get status of a connector."""
    try:
        response = requests.get(f"{KAFKA_CONNECT_URL}/connectors/{name}/status")
        response.raise_for_status()
        click.echo(response.text)
    except requests.RequestException as e:
        click.echo(f"Error getting status for '{name}': {e}")


@connector_group.command(name="restart")
@click.option("--name", required=True, help="Name of the connector.")
def restart(name: str):
    """Restart a connector."""
    try:
        response = requests.post(f"{KAFKA_CONNECT_URL}/connectors/{name}/restart")
        if response.status_code == 204:
            click.echo(f"Connector '{name}' restarted successfully.")
        else:
            click.echo(f"Unexpected response: {response.status_code} - {response.text}")
    except requests.RequestException as e:
        click.echo(f"Error restarting connector '{name}': {e}")


@connector_group.command(name="delete")
@click.option("--name", required=True, help="Name of the connector.")
def delete(name: str):
    """Delete a connector."""
    try:
        response = requests.delete(f"{KAFKA_CONNECT_URL}/connectors/{name}")
        if response.status_code == 204:
            click.echo(f"Connector '{name}' deleted successfully.")
        else:
            click.echo(f"Unexpected response: {response.status_code} - {response.text}")
    except requests.RequestException as e:
        click.echo(f"Error deleted connector '{name}': {e}")


@connector_group.command(name="pause")
@click.option("--name", required=True, help="Name of the connector")
def pause(name: str):
    """Pause a connector."""
    try:
        response = requests.put(f"{KAFKA_CONNECT_URL}/connectors/{name}/pause")
        if response.status_code == 202:
            click.echo(f"Connector '{name}' paused successfully.")
        else:
            click.echo(f"Connector '{name}' is not in a state that can be paused.")
    except requests.RequestException as e:
        click.echo(f"Error pausing connector '{name}': {e}")


@connector_group.command(name="resume")
@click.option("--name", required=True, help="Name of the connector")
def resume(name: str):
    """Resume a paused connector."""
    try:
        response = requests.put(f"{KAFKA_CONNECT_URL}/connectors/{name}/resume")
        if response.status_code == 202:
            click.echo(f"Connector '{name}' resumed successfully.")
        else:
            click.echo(f"Connector '{name}' is not in a state that can be resumed.")
    except requests.RequestException as e:
        click.echo(f"Error resuming connector '{name}': {e}")


connectors_group.add_command(sync)
connectors_group.add_command(list_connectors)
connectors_group.add_command(connectors_status)
connectors_group.add_command(restart_failed)
connector_group.add_command(status)
connector_group.add_command(restart)
connector_group.add_command(delete)
connector_group.add_command(pause)
connector_group.add_command(resume)
