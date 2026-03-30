"""Editor integration for config editing."""

import json
import os
import subprocess
import tempfile
import difflib


def get_editor():
    """Get the user's preferred editor."""
    return os.environ.get("EDITOR", os.environ.get("VISUAL", "vi"))


def edit_config(config, filename_hint="connector_config"):
    """
    Open config in user's editor for editing.

    Args:
        config: Dictionary to edit
        filename_hint: Hint for temp filename

    Returns:
        Tuple of (edited_config, was_modified) or raises on error
    """
    original_json = json.dumps(config, indent=2, sort_keys=True)

    # Create temp file with .json extension for editor syntax highlighting
    with tempfile.NamedTemporaryFile(
        mode='w',
        suffix='.json',
        prefix=f'{filename_hint}_',
        delete=False
    ) as f:
        f.write(original_json)
        temp_path = f.name

    try:
        # Open editor
        editor = get_editor()
        result = subprocess.run([editor, temp_path])

        if result.returncode != 0:
            raise EditorError(f"Editor exited with code {result.returncode}")

        # Read back modified content
        with open(temp_path, 'r') as f:
            modified_json = f.read()

        # Validate JSON
        try:
            edited_config = json.loads(modified_json)
        except json.JSONDecodeError as e:
            raise EditorError(f"Invalid JSON: {e}")

        # Check if modified
        was_modified = original_json != json.dumps(edited_config, indent=2, sort_keys=True)

        return edited_config, was_modified

    finally:
        # Clean up temp file
        try:
            os.unlink(temp_path)
        except Exception:
            pass


def generate_diff(original, modified):
    """
    Generate a colored diff between two configs.

    Args:
        original: Original config dictionary
        modified: Modified config dictionary

    Returns:
        List of diff lines
    """
    original_lines = json.dumps(original, indent=2, sort_keys=True).splitlines(keepends=True)
    modified_lines = json.dumps(modified, indent=2, sort_keys=True).splitlines(keepends=True)

    diff = list(difflib.unified_diff(
        original_lines,
        modified_lines,
        fromfile='original',
        tofile='modified',
        lineterm=''
    ))

    return diff


class EditorError(Exception):
    """Exception for editor-related errors."""
    pass
