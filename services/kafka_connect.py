import requests
import click
from typing import Dict, Any, List


class KafkaConnectManager:
    def __init__(self, kafka_connect_url: str) -> None:
        self.kafka_connect_url = kafka_connect_url

    def connector_exists(self, connector_name: str) -> bool:
        """
        Checks if a Kafka Connector exists.

        :param connector_name: Name of the Kafka Connector
        """
        url = f"{self.kafka_connect_url}/connectors/{connector_name}"
        try:
            response = requests.get(url, timeout=3)
            if response.status_code == 200:
                return True
            elif response.status_code == 404:
                return False
            else:
                print(f"Unexpected response for {connector_name}: {response.status_code}")
                return False
        except requests.exceptions.RequestException as e:
            print(f"Failed to check if connector exists ({connector_name}): {e}")
            return False

    def list_connectors(self) -> List[str]:
        """Returns list of all deployed connector names."""
        try:
            response = requests.get(f"{self.kafka_connect_url}/connectors", timeout=5)
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            print(f"Error listing connectors: {e}")
            return []

    def get_connector_status(self, connector_name: str) -> Dict[str, Any]:
        """
        Get status of a connector.

        :param connector_name: Name of the Kafka Connector
        :return: Status dict with 'name', 'connector', 'tasks' keys
        """
        try:
            response = requests.get(
                f"{self.kafka_connect_url}/connectors/{connector_name}/status", timeout=5
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            print(f"Error getting status for {connector_name}: {e}")
            return {}

    def restart_connector(self, connector_name: str) -> bool:
        """Restart a connector."""
        try:
            response = requests.post(
                f"{self.kafka_connect_url}/connectors/{connector_name}/restart", timeout=10
            )
            return response.status_code in (200, 204)
        except requests.RequestException as e:
            print(f"Error restarting connector {connector_name}: {e}")
            return False

    def restart_task(self, connector_name: str, task_id: int) -> bool:
        """Restart a specific task of a connector."""
        try:
            response = requests.post(
                f"{self.kafka_connect_url}/connectors/{connector_name}/tasks/{task_id}/restart",
                timeout=10,
            )
            return response.status_code in (200, 204)
        except requests.RequestException as e:
            print(f"Error restarting task {task_id} of {connector_name}: {e}")
            return False

    def delete_connector(self, connector_name: str) -> bool:
        """Delete a connector."""
        try:
            response = requests.delete(
                f"{self.kafka_connect_url}/connectors/{connector_name}", timeout=10
            )
            return response.status_code == 204
        except requests.RequestException as e:
            print(f"Error deleting {connector_name}: {e}")
            return False

    def get_connector_config(self, connector_name: str) -> Dict[str, Any]:
        """Get the current config of a deployed connector."""
        try:
            response = requests.get(
                f"{self.kafka_connect_url}/connectors/{connector_name}/config", timeout=5
            )
            response.raise_for_status()
            return response.json()
        except requests.RequestException as e:
            print(f"Error getting config for {connector_name}: {e}")
            return {}

    def update_connector_config(self, connector_name: str, config: Dict[str, Any]) -> bool:
        """
        Update a connector's config in-place.
        This is non-destructive and doesn't interrupt message processing.
        """
        try:
            response = requests.put(
                f"{self.kafka_connect_url}/connectors/{connector_name}/config",
                json=config,
                headers={"Content-Type": "application/json"},
                timeout=10,
            )
            if response.status_code == 200:
                click.echo(click.style(f"Successfully updated {connector_name}", fg="green"))
                return True
            else:
                click.echo(
                    click.style(f"Failed to update {connector_name}: {response.text}", fg="red")
                )
                return False
        except requests.RequestException as e:
            print(f"Error updating {connector_name}: {e}")
            return False

    def deploy_connector(self, connector_name: str, config: Dict[str, Any]) -> bool:
        """
        Deploys a Kafka Connector.

        :param connector_name: Name of the Kafka Connector
        :param config: Configuration dictionary for the Kafka connector
        """
        connector_payload = {"name": connector_name, "config": config["config"]}

        headers = {"Content-Type": "application/json"}
        print("Connector Payload JSON:")
        print(connector_payload)

        response = requests.post(
            f"{self.kafka_connect_url}/connectors", json=connector_payload, headers=headers
        )

        if response.status_code == 201:
            click.echo(click.style(f"Successfully deployed {connector_name}", fg="green"))
            return True
        elif response.status_code == 409:
            click.echo(click.style(f"Connector {connector_name} already exists.", fg="yellow"))
            return True
        else:
            click.echo(click.style(f"Failed to deploy {connector_name}: {response.text}", fg="red"))
            return False
