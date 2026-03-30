"""Kafka Connect API client."""

import requests
from .auth import get_token
from .config import get_environment


class ConnectorAPIError(Exception):
    """Exception for API errors."""
    def __init__(self, message, status_code=None, response_body=None):
        super().__init__(message)
        self.status_code = status_code
        self.response_body = response_body


class ConnectorAPI:
    """Client for Kafka Connect REST API."""

    def __init__(self, environment_name):
        self.env = get_environment(environment_name)
        if not self.env:
            raise ValueError(f"Unknown environment: {environment_name}")
        self.base_url = f"{self.env['api_base']}/v1/kafka-connect/clusters/{self.env['cluster']}"
        # Console API uses different URL structure for some endpoints (like validation)
        self.console_url = f"{self.env['console_base']}/api/kafka-connect/clusters/{self.env['cluster']}"

    def _get_headers(self):
        """Get request headers with auth token."""
        return {
            "Authorization": f"Bearer {get_token()}",
            "Content-Type": "application/json",
            "Accept": "application/json"
        }

    def _handle_response(self, response, operation):
        """Handle API response, raising appropriate errors."""
        if response.status_code >= 400:
            try:
                body = response.json()
            except Exception:
                body = response.text
            raise ConnectorAPIError(
                f"{operation} failed: {response.status_code}",
                status_code=response.status_code,
                response_body=body
            )
        return response

    def list_connectors(self):
        """List all connectors in the cluster.

        Returns:
            List of connector names
        """
        response = requests.get(
            f"{self.base_url}/connectors",
            headers=self._get_headers()
        )
        self._handle_response(response, "List connectors")
        data = response.json()
        # API returns {"connectors": [{name, info, status}, ...]}
        connectors = data.get("connectors", [])
        return [c["name"] for c in connectors]

    def list_connectors_full(self):
        """List all connectors with full details (info and status).

        Returns:
            List of connector objects with name, info, and status
        """
        response = requests.get(
            f"{self.base_url}/connectors",
            headers=self._get_headers()
        )
        self._handle_response(response, "List connectors")
        data = response.json()
        return data.get("connectors", [])

    def get_connector_config(self, connector_name):
        """Get configuration for a specific connector."""
        response = requests.get(
            f"{self.base_url}/connectors/{connector_name}/config",
            headers=self._get_headers()
        )
        self._handle_response(response, f"Get config for {connector_name}")
        data = response.json()
        # API returns {"config": {...}}
        return data.get("config", data)

    def update_connector_config(self, connector_name, config):
        """Update configuration for an existing connector."""
        response = requests.put(
            f"{self.base_url}/connectors/{connector_name}/config",
            headers=self._get_headers(),
            json=config
        )
        self._handle_response(response, f"Update config for {connector_name}")
        return response.json()

    def create_connector(self, name, config):
        """Create a new connector."""
        payload = {
            "name": name,
            "config": config
        }
        response = requests.post(
            f"{self.base_url}/connectors",
            headers=self._get_headers(),
            json=payload
        )
        self._handle_response(response, f"Create connector {name}")
        return response.json()

    def get_connector_status(self, connector_name):
        """Get status of a specific connector."""
        response = requests.get(
            f"{self.base_url}/connectors/{connector_name}/status",
            headers=self._get_headers()
        )
        self._handle_response(response, f"Get status for {connector_name}")
        data = response.json()
        # API returns {"status": {...}}
        return data.get("status", data)

    def delete_connector(self, connector_name):
        """Delete a connector."""
        response = requests.delete(
            f"{self.base_url}/connectors/{connector_name}",
            headers=self._get_headers()
        )
        self._handle_response(response, f"Delete connector {connector_name}")
        return True

    def list_connector_plugins(self):
        """List available connector plugins.

        Returns:
            List of plugin info dicts with class names
        """
        response = requests.get(
            f"{self.base_url}/connector-plugins",
            headers=self._get_headers()
        )
        self._handle_response(response, "List connector plugins")
        data = response.json()
        return data.get("connector_plugins", data)

    def validate_connector_config(self, connector_class, config):
        """Validate connector configuration before create/update.

        Uses the console API endpoint which supports validation (the public API doesn't).

        Args:
            connector_class: The connector class (e.g., 'io.debezium.connector.postgresql.PostgresConnector')
            config: The configuration dict to validate

        Returns:
            dict with 'valid' (bool) and 'errors' (list of error messages)
        """
        # Use console API for validation - the public API returns 404 for this endpoint
        response = requests.put(
            f"{self.console_url}/connector-plugins/{connector_class}/config/validate",
            headers=self._get_headers(),
            json=config
        )

        # Don't use _handle_response - validation endpoint returns 200 even with errors
        if response.status_code >= 400:
            try:
                body = response.json()
            except Exception:
                body = response.text
            raise ConnectorAPIError(
                f"Validation request failed: {response.status_code}",
                status_code=response.status_code,
                response_body=body
            )

        data = response.json()

        # Parse validation response - extract errors from config values
        errors = []
        configs = data.get("configs", [])

        for config_item in configs:
            value_info = config_item.get("value", {})
            config_errors = value_info.get("errors", [])
            config_name = value_info.get("name", "unknown")

            for error in config_errors:
                errors.append(f"{config_name}: {error}")

        return {
            "valid": len(errors) == 0,
            "errors": errors,
            "error_count": data.get("error_count", len(errors)),
            "raw_response": data
        }
