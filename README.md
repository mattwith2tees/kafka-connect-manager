# Kafka Connect Manager

A CLI tool for managing Kafka Connect connectors with a terraform-like sync workflow. Designed for GCP Pub/Sub <-> Kafka integrations but easily adaptable to other connector types.

## Features

- **Declarative Config**: Define connectors in YAML, render with Jinja2 templates
- **Terraform-like Sync**: `connectors sync` compares desired vs actual state and applies changes
- **Drift Detection**: Shows exactly what config values differ before applying
- **Safe Operations**: Dry-run mode, confirmation prompts, in-place updates without downtime
- **Health Monitoring**: Status checks, failed connector detection, bulk restart

## Installation

```bash
pip install -r requirements.txt
```

## Usage

### List all connectors
```bash
python cli.py connectors list
```

### Check connector health
```bash
python cli.py connectors status
python cli.py connectors status --failed-only
```

### Sync connectors (terraform-like workflow)
```bash
# Preview changes
python cli.py connectors sync --dry-run

# Apply changes
python cli.py connectors sync

# Auto-approve
python cli.py connectors sync -y

# Delete orphaned connectors
python cli.py connectors sync --prune
```

### Manage individual connectors
```bash
python cli.py connector status --name my-connector
python cli.py connector restart --name my-connector
python cli.py connector pause --name my-connector
python cli.py connector resume --name my-connector
python cli.py connector delete --name my-connector
```

### Restart all failed connectors
```bash
python cli.py connectors restart --all-failed
python cli.py connectors restart --all-failed --dry-run
```

## Configuration

### Directory Structure

```
configs/
└── {environment}/
    └── {variant}/
        └── connectors.yaml

resources/
├── source_connector_properties_template.json
└── sink_connector_properties_template.json
```

### Example connectors.yaml

```yaml
- name: orders-to-pubsub
  kafka_topic: orders-events
  pub_sub_topic: orders-topic
  max_tasks: 3

- name: users-from-pubsub
  kafka_topic: users-events
  pub_sub_subscription: users-sub
  max_tasks: 2
```

### Environment Variables

| Variable | Description |
|----------|-------------|
| `KAFKA_CONNECT_URL` | Kafka Connect REST API URL (default: `http://localhost:8083`) |
| `APP_ENV` | Environment name (default: `local`) |
| `APP_VARIANT` | Config variant to use (default: `default`) |
| `GCP_PROJECT_ID` | GCP project for Pub/Sub connectors |
| `GCP_CREDENTIALS_PATH` | Path to GCP service account credentials |

## Customization

The Jinja2 templates in `resources/` can be customized for your connector types. The templates receive:
- All fields from the connector definition in `connectors.yaml`
- All environment variables

## License

MIT
