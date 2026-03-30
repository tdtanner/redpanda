"""Redpanda topic management API client."""

import requests
from .auth import get_token
from .config import get_environment, get_environment_names, ENVIRONMENTS


DEFAULT_TOPIC_CONFIG = {
    "partition_count": 3,
    "replication_factor": 3,
    "configs": [{"name": "cleanup.policy", "value": "compact,delete"}]
}


class TopicAPIError(Exception):
    """Exception for topic API errors."""
    def __init__(self, message, status_code=None, response_body=None):
        super().__init__(message)
        self.status_code = status_code
        self.response_body = response_body


class TopicAPI:
    """Client for Redpanda topic management REST API."""

    def __init__(self, environment_name):
        self.env = get_environment(environment_name)
        if not self.env:
            raise ValueError(f"Unknown environment: {environment_name}")
        self.environment_name = environment_name
        self.base_url = f"{self.env['api_base']}/v1alpha2"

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
            raise TopicAPIError(
                f"{operation} failed: {response.status_code}",
                status_code=response.status_code,
                response_body=body
            )
        return response

    def list_topics(self):
        """List all topics in the cluster, excluding internal topics.

        Handles API pagination automatically.

        Returns:
            Sorted list of topic name strings
        """
        all_topics = []
        page_token = None

        while True:
            params = {}
            if page_token:
                params["page_token"] = page_token

            response = requests.get(
                f"{self.base_url}/topics",
                headers=self._get_headers(),
                params=params
            )
            self._handle_response(response, "List topics")
            data = response.json()

            topics = data.get("topics", [])
            # Filter out internal topics using the API's internal flag
            for t in topics:
                if isinstance(t, dict):
                    if not t.get("internal", False):
                        all_topics.append(t["name"])
                else:
                    all_topics.append(t)

            page_token = data.get("next_page_token")
            if not page_token:
                break

        return sorted(all_topics)

    def topic_exists(self, name):
        """Check if a topic already exists.

        Returns:
            True if topic exists, False otherwise
        """
        try:
            topics = self.list_topics()
            return name in topics
        except TopicAPIError:
            return False

    def create_topic(self, name, partition_count=3, replication_factor=3, configs=None):
        """Create a new topic.

        Args:
            name: Topic name
            partition_count: Number of partitions (default 3)
            replication_factor: Replication factor (default 3)
            configs: List of {"name": ..., "value": ...} dicts, or None for defaults

        Returns:
            Response dict from API
        """
        if configs is None:
            configs = [{"name": "cleanup.policy", "value": "compact,delete"}]

        payload = {
            "name": name,
            "partition_count": partition_count,
            "replication_factor": replication_factor,
            "configs": configs
        }
        response = requests.post(
            f"{self.base_url}/topics",
            headers=self._get_headers(),
            json=payload
        )
        self._handle_response(response, f"Create topic {name}")
        return response.json()


def diff_topics_across_envs():
    """Compare topics across all environments and find discrepancies.

    Returns:
        dict with keys:
          'topics_by_env': {env_name: set(topic_names)}
          'errors': {env_name: error_message}  — envs that failed to fetch
          'discrepancies': sorted list of topic names missing from at least one env
    """
    env_names = get_environment_names()
    topics_by_env = {}
    errors = {}

    for env_name in env_names:
        try:
            api = TopicAPI(env_name)
            topics_by_env[env_name] = set(api.list_topics())
        except (TopicAPIError, Exception) as e:
            errors[env_name] = str(e)
            topics_by_env[env_name] = set()

    # Topics that exist in at least one env but are absent from at least one other
    all_topics = set().union(*topics_by_env.values())
    discrepancies = sorted(
        t for t in all_topics
        if any(t not in topics_by_env[env] for env in env_names if env not in errors)
    )

    return {
        "topics_by_env": topics_by_env,
        "errors": errors,
        "discrepancies": discrepancies,
    }


def create_topic_all_envs(name, partition_count=3, replication_factor=3, configs=None):
    """Create a topic across all environments.

    Args:
        name: Topic name
        partition_count: Number of partitions
        replication_factor: Replication factor
        configs: List of config dicts, or None for defaults

    Returns:
        Dict mapping env_name -> ("success", None) or ("error", error_message)
    """
    results = {}
    for env_name in get_environment_names():
        try:
            api = TopicAPI(env_name)
            api.create_topic(name, partition_count, replication_factor, configs)
            results[env_name] = ("success", None)
        except TopicAPIError as e:
            results[env_name] = ("error", str(e))
        except Exception as e:
            results[env_name] = ("error", str(e))
    return results
