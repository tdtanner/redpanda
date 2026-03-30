"""OAuth token generation and caching."""

import time
import requests
from .config import AUTH_CONFIG


class TokenManager:
    """Manages OAuth token generation and caching."""

    def __init__(self):
        self._token = None
        self._expires_at = 0

    def get_token(self):
        """Get a valid OAuth token, generating a new one if needed."""
        # Return cached token if still valid (with 60s buffer)
        if self._token and time.time() < (self._expires_at - 60):
            return self._token

        return self._generate_token()

    def _generate_token(self):
        """Generate a new OAuth token using client credentials grant."""
        response = requests.post(
            AUTH_CONFIG["token_url"],
            headers={"Content-Type": "application/x-www-form-urlencoded"},
            data={
                "grant_type": "client_credentials",
                "client_id": AUTH_CONFIG["client_id"],
                "client_secret": AUTH_CONFIG["client_secret"],
                "audience": AUTH_CONFIG["audience"]
            }
        )

        response.raise_for_status()
        data = response.json()

        self._token = data["access_token"]
        # Set expiration time (tokens typically expire in 24h, but use returned value)
        expires_in = data.get("expires_in", 86400)
        self._expires_at = time.time() + expires_in

        return self._token

    def clear_token(self):
        """Clear the cached token."""
        self._token = None
        self._expires_at = 0


# Global token manager instance
_token_manager = TokenManager()


def get_token():
    """Get a valid OAuth token."""
    return _token_manager.get_token()


def clear_token():
    """Clear the cached token."""
    _token_manager.clear_token()
