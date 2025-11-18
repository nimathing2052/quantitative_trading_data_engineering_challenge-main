"""
Basic sanity checks for the FlexPower Data Engineering Challenge repository.

These tests ensure:
- The CLI runs successfully.
- Expected folders exist.
- The environment is correctly configured.
"""

from pathlib import Path
import subprocess


def test_cli_hello():
    """CLI should run and print a success message."""
    result = subprocess.run(
        ["python", "-m", "challenge.cli", "hello"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "✅" in result.stdout or "CLI is working" in result.stdout


def test_folder_structure():
    """Verify expected folder structure exists."""
    expected_folders = [
        "data/inputs",
        "data/outputs",
        "data/warehouse",
        "src/challenge",
        "tests",
    ]
    for folder in expected_folders:
        assert Path(folder).exists(), f"Missing folder: {folder}"


def test_import_modules():
    """Ensure key modules can be imported."""
    import importlib

    for mod in ["challenge.cli", "challenge.traffic_light", "challenge.join_forecasts"]:
        importlib.import_module(mod)
