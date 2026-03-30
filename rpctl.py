#!/usr/bin/env python3
"""
Redpanda Connector Manager - CLI tool for managing Kafka Connect connectors.

Usage:
    python rpctl.py                    # Interactive mode
    python rpctl.py --env acceptance   # Start with environment pre-selected
    python rpctl.py --list             # Non-interactive: list connectors
"""

import argparse
import sys

from rpctl.config import get_environment_names, ENVIRONMENTS
from rpctl.ui import run_interactive, list_connectors, console, validate_config_locally
from rpctl.api import ConnectorAPI, ConnectorAPIError
from rpctl.topic_api import TopicAPI, TopicAPIError, create_topic_all_envs, diff_topics_across_envs
from rpctl.auth import get_token


def parse_args():
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="Redpanda Connector Manager - Manage Kafka Connect connectors"
    )
    parser.add_argument(
        "--env", "-e",
        choices=get_environment_names(),
        help="Environment to connect to"
    )
    parser.add_argument(
        "--list", "-l",
        action="store_true",
        help="List connectors (non-interactive)"
    )
    parser.add_argument(
        "--status", "-s",
        metavar="CONNECTOR",
        help="Get status of a connector (non-interactive)"
    )
    parser.add_argument(
        "--config", "-c",
        metavar="CONNECTOR",
        help="Get config of a connector as JSON (non-interactive)"
    )
    parser.add_argument(
        "--validate", "-v",
        metavar="FILE",
        help="Validate a connector config JSON file without applying it"
    )
    parser.add_argument(
        "--list-topics",
        action="store_true",
        help="List topics (non-interactive, requires --env)"
    )
    parser.add_argument(
        "--create-topic",
        metavar="TOPIC_NAME",
        help="Create a topic with default config (non-interactive, requires --env or --all-envs)"
    )
    parser.add_argument(
        "--all-envs",
        action="store_true",
        help="Apply --create-topic to all environments"
    )
    parser.add_argument(
        "--diff-topics",
        action="store_true",
        help="Show topics that are missing from one or more clusters (exits 1 if discrepancies found)"
    )
    parser.add_argument(
        "--filter",
        metavar="SUBSTRING",
        help="Filter topics by substring when used with --diff-topics or --list-topics"
    )
    parser.add_argument(
        "--create-missing",
        action="store_true",
        help="After a filtered --diff-topics, create any missing topics without prompting"
    )

    return parser.parse_args()


def main():
    """Main entry point."""
    args = parse_args()

    # --create-topic requires --env or --all-envs
    if args.create_topic and not args.env and not args.all_envs:
        console.print("[red]Error: --create-topic requires --env or --all-envs[/red]")
        sys.exit(1)

    # Non-interactive modes require --env
    if (args.list or args.status or args.config or args.validate or args.list_topics) and not args.env:
        console.print("[red]Error: --env is required for non-interactive mode[/red]")
        sys.exit(1)

    # Non-interactive: list connectors
    if args.list:
        try:
            get_token()
            api = ConnectorAPI(args.env)
            connectors = api.list_connectors()
            for name in sorted(connectors):
                print(name)
        except Exception as e:
            console.print(f"[red]Error: {e}[/red]")
            sys.exit(1)
        return

    # Non-interactive: get connector status
    if args.status:
        try:
            import json
            get_token()
            api = ConnectorAPI(args.env)
            status = api.get_connector_status(args.status)
            print(json.dumps(status, indent=2))
        except Exception as e:
            console.print(f"[red]Error: {e}[/red]")
            sys.exit(1)
        return

    # Non-interactive: get connector config
    if args.config:
        try:
            import json
            get_token()
            api = ConnectorAPI(args.env)
            config = api.get_connector_config(args.config)
            print(json.dumps(config, indent=2))
        except Exception as e:
            console.print(f"[red]Error: {e}[/red]")
            sys.exit(1)
        return

    # Non-interactive: validate config file
    if args.validate:
        import json
        try:
            with open(args.validate, 'r') as f:
                config = json.load(f)
        except FileNotFoundError:
            console.print(f"[red]Error: File not found: {args.validate}[/red]")
            sys.exit(1)
        except json.JSONDecodeError as e:
            console.print(f"[red]Error: Invalid JSON in {args.validate}: {e}[/red]")
            sys.exit(1)

        connector_class = config.get("connector.class")
        if not connector_class:
            console.print("[red]Error: connector.class is required in config[/red]")
            sys.exit(1)

        has_errors = False

        # Local validation first
        console.print("[dim]Running local config validation...[/dim]")
        warnings = validate_config_locally(config)
        if warnings:
            has_errors = True
            console.print(f"\n[yellow]⚠ Configuration warnings ({len(warnings)}):[/yellow]\n")
            for warning in warnings:
                console.print(f"  [yellow]• {warning}[/yellow]")
            console.print()

        # Try API validation
        try:
            get_token()
            api = ConnectorAPI(args.env)
            console.print(f"[dim]Attempting API validation against {connector_class}...[/dim]")
            result = api.validate_connector_config(connector_class, config)

            if result["valid"]:
                console.print("[green]✓ API validation passed[/green]")
            else:
                has_errors = True
                error_count = result.get("error_count", len(result["errors"]))
                console.print(f"\n[red]✗ API validation failed with {error_count} error(s):[/red]\n")
                for error in result["errors"]:
                    console.print(f"  [red]• {error}[/red]")
        except ConnectorAPIError as e:
            if e.status_code == 404:
                console.print("[dim]API validation not available (endpoint not found)[/dim]")
            else:
                console.print(f"[yellow]Warning: API validation error: {e}[/yellow]")

        if has_errors:
            console.print("\n[red]✗ Validation found issues[/red]")
            sys.exit(1)
        else:
            console.print("\n[green]✓ Configuration looks valid[/green]")
            sys.exit(0)
        return

    # Non-interactive: diff topics across all clusters
    if args.diff_topics:
        if args.create_missing and not args.filter:
            console.print("[red]Error: --create-missing requires --filter[/red]")
            sys.exit(1)
        try:
            get_token()
            from rpctl.ui import diff_topics_view
            all_good = diff_topics_view(filter_str=args.filter, create_missing=args.create_missing)
            sys.exit(0 if all_good else 1)
        except Exception as e:
            console.print(f"[red]Error: {e}[/red]")
            sys.exit(1)

    # Non-interactive: list topics
    if args.list_topics:
        try:
            get_token()
            api = TopicAPI(args.env)
            topics = api.list_topics()
            if args.filter:
                topics = [t for t in topics if args.filter in t]
            for name in topics:
                print(name)
        except TopicAPIError as e:
            console.print(f"[red]Error: {e}[/red]")
            sys.exit(1)
        return

    # Non-interactive: create topic
    if args.create_topic:
        try:
            get_token()
            if args.all_envs:
                results = create_topic_all_envs(args.create_topic)
                all_ok = True
                for env_name, (status, err) in results.items():
                    if status == "success":
                        console.print(f"[green]✓ {env_name}: created[/green]")
                    else:
                        console.print(f"[red]✗ {env_name}: {err}[/red]")
                        all_ok = False
                if not all_ok:
                    sys.exit(1)
            else:
                api = TopicAPI(args.env)
                api.create_topic(args.create_topic)
                console.print(f"[green]✓ Created topic '{args.create_topic}' on {args.env}[/green]")
        except TopicAPIError as e:
            console.print(f"[red]Error: {e}[/red]")
            sys.exit(1)
        return

    # Interactive mode
    run_interactive(initial_env=args.env)


if __name__ == "__main__":
    main()
