import os
import yaml
import json
import jinja2
from typing import List, Dict, Any, Optional
from pathlib import Path


class KafkaConfigManager:
    def __init__(
        self,
        environment: str,
        variant: str,
        base_path: Optional[Path] = None,
        template_path: Optional[Path] = None,
    ) -> None:
        """
        :param environment: The deployment environment (e.g., dev, stg, prd)
        :param variant: The application variant or configuration set
        :param base_path: The base directory where all configs are stored.
        :param template_path: The directory where all Jinja templates are stored.
        """
        self.environment = environment
        self.variant = variant

        ROOT_DIR = Path(__file__).resolve().parent.parent
        self.base_path = base_path or ROOT_DIR / "configs" / environment
        self.template_path = template_path or ROOT_DIR / "resources"
        self.env = jinja2.Environment(loader=jinja2.FileSystemLoader(self.template_path))

    def load_env_vars(self) -> Dict[str, str]:
        """
        Loads set of required env vars from OS.
        """
        return dict(os.environ)

    def load_config(self) -> List[Dict[str, Any]]:
        """
        Loads the environment-level master yaml config of all connectors.

        :return: List of connector configs
        """
        config_path = self.base_path / self.variant / "connectors.yaml"

        if not os.path.exists(config_path):
            raise FileNotFoundError(f"Connectors config not found at: {config_path}")

        with open(config_path, "r") as f:
            return yaml.safe_load(f)

    def render_connector_config(
        self, connector_data: Dict[str, Any], env_vars: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Renders a single Kafka connector config using a Jinja template.

        :param connector_data: Dictionary of config values from connectors.yaml file
        :param env_vars: OS environment variables
        :return: Rendered connector config as a dictionary
        """
        direction = self.variant.split("-")[0]
        template_file = f"{direction}_connector_properties_template.json"
        template = self.env.get_template(template_file)

        context = {**connector_data, **(env_vars or {})}
        rendered = json.loads(template.render(context))
        return rendered
