"""Environment configuration loaded from config.json.

Copy config.example.json to config.json and fill in your Redpanda cluster details.
The config.json file is gitignored and should never be committed.
"""

import json
import os
import sys

_CONFIG_FILE = os.path.join(os.path.dirname(os.path.dirname(__file__)), "config.json")
_EXAMPLE_FILE = os.path.join(os.path.dirname(os.path.dirname(__file__)), "config.example.json")


def _load_config():
    if not os.path.exists(_CONFIG_FILE):
        print(
            f"Error: config.json not found.\n"
            f"Copy config.example.json to config.json and fill in your cluster details:\n"
            f"  cp config.example.json config.json",
            file=sys.stderr,
        )
        sys.exit(1)

    with open(_CONFIG_FILE, "r") as f:
        try:
            return json.load(f)
        except json.JSONDecodeError as e:
            print(f"Error: config.json is not valid JSON: {e}", file=sys.stderr)
            sys.exit(1)


_config = _load_config()

ENVIRONMENTS = _config.get("environments", {})
AUTH_CONFIG = _config.get("auth", {})

# Validate required auth fields
for _field in ("token_url", "client_id", "client_secret", "audience"):
    if not AUTH_CONFIG.get(_field):
        print(
            f"Error: config.json is missing required auth field: '{_field}'.\n"
            f"See config.example.json for the expected format.",
            file=sys.stderr,
        )
        sys.exit(1)

if not ENVIRONMENTS:
    print(
        "Error: config.json has no environments defined.\n"
        "See config.example.json for the expected format.",
        file=sys.stderr,
    )
    sys.exit(1)


def get_environment_names():
    """Return list of environment names for selection."""
    return list(ENVIRONMENTS.keys())


def get_environment(name):
    """Get environment configuration by name."""
    return ENVIRONMENTS.get(name)
