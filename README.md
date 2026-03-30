# rpctl — Redpanda Manager

A terminal UI (TUI) and CLI tool for managing Kafka Connect connectors and topics on [Redpanda Cloud](https://redpanda.com/redpanda-cloud) (BYOC clusters).

## Features

- **Interactive TUI** — menu-driven interface for day-to-day operations
- **Connector management** — list, create, update, view status, and validate configs
- **Topic management** — list, create, and diff topics across clusters
- **Cross-cluster diff** — identify topics missing from one or more environments, with optional auto-create
- **CLI flags** — scriptable non-interactive mode for CI/CD pipelines

## Requirements

- Python 3.8+
- A Redpanda Cloud account with BYOC cluster(s)
- An OAuth2 service account (client ID + secret) with appropriate permissions

## Setup

**1. Install dependencies**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

**2. Configure your clusters**

```bash
cp config.example.json config.json
```

Edit `config.json` with your cluster details. You can define as many environments as you need (e.g. `acceptance`, `staging`, `production`).

```json
{
  "environments": {
    "production": {
      "name": "Production",
      "api_base": "https://api-XXXXXXXX.CLUSTERID.byoc.prd.cloud.redpanda.com",
      "console_base": "https://console-XXXXXXXX.CLUSTERID.byoc.prd.cloud.redpanda.com",
      "cluster": "redpanda"
    }
  },
  "auth": {
    "token_url": "https://auth.prd.cloud.redpanda.com/oauth/token",
    "client_id": "YOUR_CLIENT_ID",
    "client_secret": "YOUR_CLIENT_SECRET",
    "audience": "cloudv2-production.redpanda.cloud"
  }
}
```

Find your cluster URLs in the Redpanda Cloud Console under **Clusters > Overview**. Create a service account under **Security > Service Accounts** to get your `client_id` and `client_secret`.

> `config.json` is gitignored and will never be committed.

**3. Run**

```bash
python rpctl.py                        # Interactive mode
python rpctl.py --env production       # Start with environment pre-selected
```

## CLI Reference

```
python rpctl.py [--env ENV] [OPTIONS]

Connector options:
  --list, -l                List connectors (non-interactive)
  --status CONNECTOR        Get connector status as JSON
  --config CONNECTOR        Get connector config as JSON
  --validate FILE           Validate a connector config JSON file

Topic options:
  --list-topics             List topics (requires --env)
  --filter SUBSTRING        Filter topics by substring
  --create-topic NAME       Create topic with default config (requires --env or --all-envs)
  --all-envs                Apply --create-topic to all environments
  --diff-topics             Show topics missing from one or more clusters (exits 1 if discrepancies)
  --create-missing          After a filtered --diff-topics, create missing topics (requires --filter)
```

### Examples

```bash
# List all connectors in production
python rpctl.py --env production --list

# Show topic discrepancies across all clusters
python rpctl.py --diff-topics

# Find and create missing topics matching a prefix (CI-friendly)
python rpctl.py --diff-topics --filter my-service --create-missing

# Validate a connector config file before deploying
python rpctl.py --env staging --validate my-connector.json
```

## Creating a PostgreSQL Connector

A template is provided at `psql_template.json`. In interactive mode, choose option **[3] Create new PostgreSQL connector** to open the template in your `$EDITOR` pre-filled with sensible defaults.

## Default Topic Config

Topics are created with:
- **3 partitions**
- **Replication factor 3**
- **cleanup.policy: compact,delete**

These can be customized interactively (option **[7] Create topic**).
