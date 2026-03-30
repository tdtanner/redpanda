"""Terminal UI using rich library."""

import json
import os
import sys

from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.prompt import Prompt, Confirm
from rich.syntax import Syntax
from rich import print as rprint

from .config import ENVIRONMENTS, get_environment_names
from .api import ConnectorAPI, ConnectorAPIError
from .topic_api import TopicAPI, TopicAPIError, create_topic_all_envs, diff_topics_across_envs, DEFAULT_TOPIC_CONFIG
from .editor import edit_config, generate_diff, EditorError
from .auth import get_token


console = Console()


def validate_config_locally(config, is_update=False):
    """Perform local validation checks on connector config.

    Args:
        config: Configuration dict to validate
        is_update: If True, this is an update to existing connector (password should use secretsManager)

    Returns:
        List of warning messages (empty if no issues)
    """
    warnings = []
    connector_class = config.get("connector.class", "")

    # Check for required fields
    if not connector_class:
        warnings.append("connector.class is required")

    if not config.get("name"):
        warnings.append("name is required")

    # PostgreSQL-specific checks
    if "postgresql" in connector_class.lower():
        # Check for plain text passwords - only warn on updates (creation requires plain text,
        # then Redpanda creates the secret in AWS Secrets Manager)
        if is_update:
            password = config.get("database.password", "")
            if password and not password.startswith("${secretsManager:"):
                warnings.append(
                    "database.password uses plain text - for updates, use "
                    "${secretsManager:secret-name:database.password} format"
                )

        # Check SSL mode - 'require' can cause timeouts if not properly configured
        sslmode = config.get("database.sslmode", "")
        if sslmode == "require":
            warnings.append(
                "database.sslmode='require' can cause connection timeouts if SSL "
                "is not properly configured on the database. Working connectors use 'disable'."
            )

        # Check table.include.list format
        tables = config.get("table.include.list", "")
        dbname = config.get("database.dbname", "")
        if tables and dbname:
            # Check if any table entry starts with the database name
            table_entries = [t.strip() for t in tables.split(",")]
            needs_prefix = all(not t.startswith(dbname + ".") for t in table_entries)
            if needs_prefix:
                warnings.append(
                    f"table.include.list may need database prefix. "
                    f"Expected format: {dbname}.public.table_name (current: {table_entries[0]})"
                )

        # Check for required PostgreSQL fields
        required_pg_fields = ["database.hostname", "database.user", "database.dbname", "topic.prefix"]
        for field in required_pg_fields:
            if not config.get(field):
                warnings.append(f"{field} is required for PostgreSQL connector")

    return warnings


def validate_and_display_errors(api, config, is_update=False):
    """Validate connector config and display any errors.

    Args:
        api: ConnectorAPI instance
        config: Configuration dict to validate
        is_update: True if updating existing connector, False if creating new

    Returns:
        True if valid (or only warnings), False if blocking errors found
    """
    connector_class = config.get("connector.class")
    if not connector_class:
        console.print("[red]Error: connector.class is required in config[/red]")
        return False

    # First, run local validation checks
    console.print("[dim]Running local config validation...[/dim]")
    warnings = validate_config_locally(config, is_update=is_update)

    if warnings:
        console.print(f"\n[yellow]⚠ Configuration warnings ({len(warnings)}):[/yellow]\n")
        for warning in warnings:
            console.print(f"  [yellow]• {warning}[/yellow]")
        console.print()

    # Try remote validation (may not be available)
    console.print(f"[dim]Attempting API validation against {connector_class}...[/dim]")

    try:
        result = api.validate_connector_config(connector_class, config)

        if result["valid"]:
            console.print("[green]✓ API validation passed[/green]")
            return len(warnings) == 0  # Return False if we had warnings

        # Display errors
        error_count = result.get("error_count", len(result["errors"]))
        console.print(f"\n[red]✗ API validation failed with {error_count} error(s):[/red]\n")

        for error in result["errors"]:
            console.print(f"  [red]• {error}[/red]")

        console.print()
        return False

    except ConnectorAPIError as e:
        if e.status_code == 404:
            console.print("[dim]API validation not available (endpoint not found)[/dim]")
        else:
            console.print(f"[yellow]Warning: API validation failed: {e}[/yellow]")
            if e.response_body:
                console.print(f"[dim]{e.response_body}[/dim]")

        # Return based on local warnings only
        if warnings:
            return False  # Had warnings, consider invalid
        console.print("[green]✓ Local validation passed (API validation unavailable)[/green]")
        return True


def clear_screen():
    """Clear the terminal screen."""
    os.system('clear' if os.name != 'nt' else 'cls')


def display_header(environment=None):
    """Display the application header."""
    env_text = f" [{environment}]" if environment else ""
    console.print(Panel(
        f"[bold cyan]Redpanda Manager[/bold cyan]{env_text}",
        expand=False
    ))


def select_environment():
    """Display environment selection and return selected environment."""
    console.print("\n[bold]Select Environment:[/bold]")

    env_names = get_environment_names()
    for i, name in enumerate(env_names, 1):
        env = ENVIRONMENTS[name]
        console.print(f"  [{i}] {env['name']}")

    while True:
        choice = Prompt.ask("\nChoice", default="1")
        try:
            idx = int(choice) - 1
            if 0 <= idx < len(env_names):
                return env_names[idx]
        except ValueError:
            # Try matching by name
            if choice.lower() in env_names:
                return choice.lower()

        console.print("[red]Invalid choice. Please try again.[/red]")


def display_menu():
    """Display the main menu."""
    menu = """
[bold]Actions:[/bold]
  [1] List connectors
  [2] Update existing connector
  [3] Create new PostgreSQL connector
  [4] View connector status
  [5] Change environment
  [6] List topics
  [7] Create topic
  [8] Diff topics across clusters
  [q] Quit
"""
    console.print(menu)


def list_connectors(api):
    """List all connectors and display in a table."""
    try:
        connectors = api.list_connectors()

        if not connectors:
            console.print("[yellow]No connectors found.[/yellow]")
            return []

        table = Table(title="Connectors")
        table.add_column("#", style="dim")
        table.add_column("Name", style="cyan")

        for i, name in enumerate(sorted(connectors), 1):
            table.add_row(str(i), name)

        console.print(table)
        return sorted(connectors)

    except ConnectorAPIError as e:
        console.print(f"[red]Error listing connectors: {e}[/red]")
        if e.response_body:
            console.print(f"[dim]{e.response_body}[/dim]")
        return []


def select_connector(connectors):
    """Let user select a connector from a list."""
    if not connectors:
        return None

    while True:
        choice = Prompt.ask("\nSelect connector number (or 'b' to go back)")

        if choice.lower() == 'b':
            return None

        try:
            idx = int(choice) - 1
            if 0 <= idx < len(connectors):
                return connectors[idx]
        except ValueError:
            # Try matching by name
            if choice in connectors:
                return choice

        console.print("[red]Invalid choice. Please try again.[/red]")


def update_connector(api):
    """Update an existing connector's configuration."""
    console.print("\n[bold]Update Connector[/bold]")

    # List and select connector
    connectors = list_connectors(api)
    if not connectors:
        return

    connector_name = select_connector(connectors)
    if not connector_name:
        return

    # Fetch current config
    try:
        console.print(f"\n[dim]Fetching config for {connector_name}...[/dim]")
        config = api.get_connector_config(connector_name)
    except ConnectorAPIError as e:
        console.print(f"[red]Error fetching config: {e}[/red]")
        return

    # Open in editor
    console.print(f"[dim]Opening in editor ({os.environ.get('EDITOR', 'vi')})...[/dim]")
    try:
        edited_config, was_modified = edit_config(config, connector_name)
    except EditorError as e:
        console.print(f"[red]Editor error: {e}[/red]")
        return

    if not was_modified:
        console.print("[yellow]No changes made.[/yellow]")
        return

    # Show diff
    console.print("\n[bold]Changes:[/bold]")
    diff_lines = generate_diff(config, edited_config)
    for line in diff_lines:
        if line.startswith('+') and not line.startswith('+++'):
            console.print(f"[green]{line.rstrip()}[/green]")
        elif line.startswith('-') and not line.startswith('---'):
            console.print(f"[red]{line.rstrip()}[/red]")
        elif line.startswith('@@'):
            console.print(f"[cyan]{line.rstrip()}[/cyan]")
        else:
            console.print(line.rstrip())

    # Validate config before applying
    if not validate_and_display_errors(api, edited_config, is_update=True):
        if not Confirm.ask("[yellow]Config has validation errors. Apply anyway?[/yellow]"):
            console.print("[yellow]Cancelled.[/yellow]")
            return

    # Confirm apply
    if not Confirm.ask("\nApply changes?"):
        console.print("[yellow]Cancelled.[/yellow]")
        return

    # Apply changes
    try:
        console.print("[dim]Applying changes...[/dim]")
        result = api.update_connector_config(connector_name, edited_config)
        console.print(f"[green]Successfully updated {connector_name}[/green]")
    except ConnectorAPIError as e:
        console.print(f"[red]Error updating connector: {e}[/red]")
        if e.response_body:
            console.print(f"[dim]{json.dumps(e.response_body, indent=2)}[/dim]")


def create_connector(api):
    """Create a new PostgreSQL connector from template."""
    console.print("\n[bold]Create New PostgreSQL Connector[/bold]")

    # Load template
    template_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), 'psql_template.json')
    try:
        with open(template_path, 'r') as f:
            template = json.load(f)
    except FileNotFoundError:
        console.print(f"[red]Template not found: {template_path}[/red]")
        return
    except json.JSONDecodeError as e:
        console.print(f"[red]Invalid template JSON: {e}[/red]")
        return

    console.print("""
[yellow]Fill in the following required fields in the template:[/yellow]
  - name: Unique connector name
  - database.hostname: Database host
  - database.user: Database username
  - database.password: Password (or secrets manager reference)
  - database.dbname: Database name
  - table.include.list: Tables to capture (comma-separated)
  - topic.prefix: Prefix for Kafka topics
""")

    # Open in editor
    console.print(f"[dim]Opening template in editor ({os.environ.get('EDITOR', 'vi')})...[/dim]")
    try:
        edited_config, _ = edit_config(template, "new_connector")
    except EditorError as e:
        console.print(f"[red]Editor error: {e}[/red]")
        return

    # Validate connector name
    connector_name = edited_config.get("name", "").strip()
    if not connector_name:
        console.print("[red]Error: Connector name is required.[/red]")
        return

    # Show final config
    console.print("\n[bold]Connector Configuration:[/bold]")
    syntax = Syntax(json.dumps(edited_config, indent=2), "json", theme="monokai")
    console.print(syntax)

    # Validate config before creating
    if not validate_and_display_errors(api, edited_config, is_update=False):
        if not Confirm.ask("[yellow]Config has validation errors. Create anyway?[/yellow]"):
            console.print("[yellow]Cancelled.[/yellow]")
            return

    # Confirm create
    if not Confirm.ask(f"\nCreate connector '{connector_name}'?"):
        console.print("[yellow]Cancelled.[/yellow]")
        return

    # Create connector
    try:
        console.print("[dim]Creating connector...[/dim]")
        result = api.create_connector(connector_name, edited_config)
        console.print(f"[green]Successfully created connector: {connector_name}[/green]")
    except ConnectorAPIError as e:
        console.print(f"[red]Error creating connector: {e}[/red]")
        if e.response_body:
            console.print(f"[dim]{json.dumps(e.response_body, indent=2)}[/dim]")


def view_connector_status(api):
    """View status of a connector."""
    console.print("\n[bold]Connector Status[/bold]")

    # List and select connector
    connectors = list_connectors(api)
    if not connectors:
        return

    connector_name = select_connector(connectors)
    if not connector_name:
        return

    # Fetch status
    try:
        status = api.get_connector_status(connector_name)

        console.print(f"\n[bold]Status for {connector_name}:[/bold]")

        # Connector state
        connector_state = status.get("connector", {})
        state = connector_state.get("state", "UNKNOWN")
        state_color = "green" if state == "RUNNING" else "red" if state == "FAILED" else "yellow"
        console.print(f"  Connector: [{state_color}]{state}[/{state_color}]")

        if connector_state.get("worker_id"):
            console.print(f"  Worker: {connector_state['worker_id']}")

        # Task states
        tasks = status.get("tasks", [])
        if tasks:
            console.print(f"\n  [bold]Tasks ({len(tasks)}):[/bold]")
            for task in tasks:
                task_id = task.get("id", "?")
                task_state = task.get("state", "UNKNOWN")
                task_color = "green" if task_state == "RUNNING" else "red" if task_state == "FAILED" else "yellow"
                console.print(f"    Task {task_id}: [{task_color}]{task_state}[/{task_color}]")

                if task.get("trace"):
                    console.print(f"      [dim]Error: {task['trace'][:200]}...[/dim]")

    except ConnectorAPIError as e:
        console.print(f"[red]Error fetching status: {e}[/red]")
        if e.response_body:
            console.print(f"[dim]{e.response_body}[/dim]")


def list_topics_view(topic_api):
    """List all topics and display in a table."""
    try:
        topics = topic_api.list_topics()

        if not topics:
            console.print("[yellow]No topics found.[/yellow]")
            return

        table = Table(title="Topics")
        table.add_column("#", style="dim")
        table.add_column("Name", style="cyan")

        for i, name in enumerate(topics, 1):
            table.add_row(str(i), name)

        console.print(table)

    except TopicAPIError as e:
        console.print(f"[red]Error listing topics: {e}[/red]")
        if e.response_body:
            console.print(f"[dim]{e.response_body}[/dim]")


def create_topic_interactive(environment):
    """Interactively create a topic on one or all environments."""
    console.print("\n[bold]Create Topic[/bold]")

    # Prompt for topic name
    while True:
        name = Prompt.ask("Topic name").strip()
        if not name:
            console.print("[red]Topic name cannot be empty.[/red]")
            continue
        if " " in name:
            console.print("[red]Topic name cannot contain spaces.[/red]")
            continue
        break

    # Show defaults
    defaults = DEFAULT_TOPIC_CONFIG
    console.print(f"""
[bold]Default configuration:[/bold]
  Partition count:     [cyan]{defaults['partition_count']}[/cyan]
  Replication factor:  [cyan]{defaults['replication_factor']}[/cyan]
  Cleanup policy:      [cyan]{defaults['configs'][0]['value']}[/cyan]
""")

    partition_count = defaults["partition_count"]
    replication_factor = defaults["replication_factor"]
    cleanup_policy = defaults["configs"][0]["value"]

    if Confirm.ask("Customize these settings?", default=False):
        partition_count = int(Prompt.ask("Partition count", default=str(partition_count)))
        replication_factor = int(Prompt.ask("Replication factor", default=str(replication_factor)))
        cleanup_policy = Prompt.ask("Cleanup policy", default=cleanup_policy)

    configs = [{"name": "cleanup.policy", "value": cleanup_policy}]

    # Scope selection
    console.print("\n[bold]Apply to:[/bold]")
    console.print("  [1] All clusters (acceptance, staging, production)")
    env_display = ENVIRONMENTS[environment]["name"]
    console.print(f"  [2] Current environment only ({env_display})")

    while True:
        scope = Prompt.ask("\nChoice", default="1")
        if scope in ("1", "2"):
            break
        console.print("[red]Please enter 1 or 2.[/red]")

    apply_all = scope == "1"

    # Confirm
    target = "all clusters" if apply_all else env_display
    console.print(f"\n[bold]Summary:[/bold]")
    console.print(f"  Topic:              [cyan]{name}[/cyan]")
    console.print(f"  Partition count:    [cyan]{partition_count}[/cyan]")
    console.print(f"  Replication factor: [cyan]{replication_factor}[/cyan]")
    console.print(f"  Cleanup policy:     [cyan]{cleanup_policy}[/cyan]")
    console.print(f"  Target:             [cyan]{target}[/cyan]")

    if not Confirm.ask(f"\nCreate topic '{name}' on {target}?"):
        console.print("[yellow]Cancelled.[/yellow]")
        return

    # Execute
    if apply_all:
        env_names = get_environment_names()
        console.print()

        results = {}
        for env_name in env_names:
            env_label = ENVIRONMENTS[env_name]["name"]
            console.print(f"[dim]Creating on {env_label}...[/dim]")
            try:
                api = TopicAPI(env_name)
                api.create_topic(name, partition_count, replication_factor, configs)
                results[env_name] = ("success", None)
            except TopicAPIError as e:
                results[env_name] = ("error", str(e))
            except Exception as e:
                results[env_name] = ("error", str(e))

        # Results table
        console.print()
        table = Table(title=f"Results: {name}")
        table.add_column("Environment", style="bold")
        table.add_column("Status")

        for env_name in env_names:
            status, err = results[env_name]
            env_label = ENVIRONMENTS[env_name]["name"]
            if status == "success":
                table.add_row(env_label, "[green]✓ Created[/green]")
            else:
                table.add_row(env_label, f"[red]✗ {err}[/red]")

        console.print(table)

    else:
        try:
            console.print(f"[dim]Creating topic...[/dim]")
            api = TopicAPI(environment)
            api.create_topic(name, partition_count, replication_factor, configs)
            console.print(f"[green]✓ Successfully created topic '{name}' on {env_display}[/green]")
        except TopicAPIError as e:
            console.print(f"[red]Error creating topic: {e}[/red]")
            if e.response_body:
                console.print(f"[dim]{json.dumps(e.response_body, indent=2) if isinstance(e.response_body, dict) else e.response_body}[/dim]")


def diff_topics_view(filter_str=None, create_missing=False):
    """Fetch topics from all clusters and display a discrepancy matrix.

    Args:
        filter_str: Optional substring to filter topic names.
        create_missing: If True, create missing topics without prompting
                        (only applies when filter_str is set).
    """
    env_names = get_environment_names()
    env_labels = [ENVIRONMENTS[e]["name"] for e in env_names]

    console.print("\n[dim]Fetching topics from all clusters...[/dim]")
    result = diff_topics_across_envs()

    topics_by_env = result["topics_by_env"]
    errors = result["errors"]
    discrepancies = result["discrepancies"]

    if filter_str:
        discrepancies = [t for t in discrepancies if filter_str in t]

    # Warn about any envs that failed to fetch
    for env_name, err in errors.items():
        console.print(f"[yellow]Warning: could not fetch topics from {ENVIRONMENTS[env_name]['name']}: {err}[/yellow]")

    filter_note = f" matching '{filter_str}'" if filter_str else ""
    if not discrepancies:
        console.print(f"[green]✓ All topics{filter_note} are consistent across clusters.[/green]")
        return True

    # Build matrix table — only rows with at least one missing entry
    title = f"Topic Discrepancies ({len(discrepancies)} found{filter_note})"
    table = Table(title=title)
    table.add_column("Topic", style="cyan", no_wrap=True)
    for label in env_labels:
        table.add_column(label, justify="center")

    for topic in discrepancies:
        row = [topic]
        for env_name in env_names:
            if env_name in errors:
                row.append("[yellow]?[/yellow]")
            elif topic in topics_by_env[env_name]:
                row.append("[green]✓[/green]")
            else:
                row.append("[red]✗[/red]")
        table.add_row(*row)

    console.print(table)

    # Summary: count missing per env
    console.print()
    missing_by_env = {}
    for env_name, label in zip(env_names, env_labels):
        if env_name in errors:
            continue
        missing = [t for t in discrepancies if t not in topics_by_env[env_name]]
        if missing:
            missing_by_env[env_name] = missing
            console.print(f"  [red]{len(missing)} topic(s) missing from {label}[/red]")

    # Offer to create missing topics when a filter is active
    if filter_str and missing_by_env:
        console.print()
        total_missing = sum(len(v) for v in missing_by_env.values())
        if create_missing or Confirm.ask(f"Create {total_missing} missing topic(s) on affected cluster(s)?", default=False):
            _create_missing_topics(missing_by_env)

    return False  # indicates discrepancies found


def _create_missing_topics(missing_by_env):
    """Create missing topics on the environments that need them, with per-env confirmation."""
    console.print()
    for env_name, topics in missing_by_env.items():
        env_label = ENVIRONMENTS[env_name]["name"]

        console.print(f"[bold]Topics to create on {env_label}:[/bold]")
        for topic in topics:
            console.print(f"  • {topic}")

        if not Confirm.ask(f"Confirm create on {env_label}?", default=False):
            console.print(f"[yellow]Skipped {env_label}.[/yellow]")
            console.print()
            continue

        console.print()
        for topic in topics:
            try:
                TopicAPI(env_name).create_topic(topic)
                console.print(f"  [green]✓ {topic}[/green]")
            except TopicAPIError as e:
                console.print(f"  [red]✗ {topic} — {e}[/red]")
        console.print()


def run_interactive(initial_env=None):
    """Run the interactive TUI."""
    clear_screen()
    display_header()

    # Authenticate first
    console.print("\n[dim]Authenticating...[/dim]")
    try:
        get_token()
        console.print("[green]Authentication successful.[/green]")
    except Exception as e:
        console.print(f"[red]Authentication failed: {e}[/red]")
        sys.exit(1)

    # Select environment
    if initial_env:
        environment = initial_env
    else:
        environment = select_environment()

    api = ConnectorAPI(environment)

    while True:
        clear_screen()
        display_header(ENVIRONMENTS[environment]["name"])
        display_menu()

        choice = Prompt.ask("Choice", default="1")

        if choice == "1":
            console.print("\n[bold]Connectors[/bold]")
            list_connectors(api)
            Prompt.ask("\nPress Enter to continue")

        elif choice == "2":
            update_connector(api)
            Prompt.ask("\nPress Enter to continue")

        elif choice == "3":
            create_connector(api)
            Prompt.ask("\nPress Enter to continue")

        elif choice == "4":
            view_connector_status(api)
            Prompt.ask("\nPress Enter to continue")

        elif choice == "5":
            environment = select_environment()
            api = ConnectorAPI(environment)

        elif choice == "6":
            console.print("\n[bold]Topics[/bold]")
            list_topics_view(TopicAPI(environment))
            Prompt.ask("\nPress Enter to continue")

        elif choice == "7":
            create_topic_interactive(environment)
            Prompt.ask("\nPress Enter to continue")

        elif choice == "8":
            filter_str = Prompt.ask("\nFilter by substring (leave blank for all)", default="")
            diff_topics_view(filter_str=filter_str or None)
            Prompt.ask("\nPress Enter to continue")

        elif choice.lower() == "q":
            console.print("[dim]Goodbye![/dim]")
            break

        else:
            console.print("[red]Invalid choice.[/red]")
