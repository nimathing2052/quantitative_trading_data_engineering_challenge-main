"""
Basic sanity checks for the FlexPower Data Engineering Challenge repository.

These tests ensure:
- The CLI runs successfully.
- Expected folders exist.
- The environment is correctly configured.
"""

from pathlib import Path
import sys

from conftest import run_cli


def test_cli_hello():
    """CLI should run and print a success message."""
    # run_cli() raises on error, so if we get here it succeeded
    # Just verify the command runs without error
    result = run_cli(["hello"])
    assert result.returncode == 0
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

    # Add src to Python path if not already there
    repo_root = Path(__file__).resolve().parents[1]
    src_path = repo_root / "src"
    if str(src_path) not in sys.path:
        sys.path.insert(0, str(src_path))

    for mod in ["challenge.cli", "challenge.traffic_light", "challenge.join_forecasts"]:
        importlib.import_module(mod)
