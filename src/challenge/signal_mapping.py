"""
Signal mapping utilities for traffic light signals.
Converts categorical signals to numeric scores based on GCC balance thresholds.
"""

from typing import Dict

# Signal to numeric score mapping based on GCC balance thresholds
# Reference: Netztransparenz GCC balance traffic light documentation
SIGNAL_SCORES: Dict[str, float] = {
    "RED_POS": 2.0,  # Deficit ≥80%
    "YELLOW_POS": 1.5,  # Deficit 60-80%
    "GREEN_POS": 1.0,  # Deficit 500MW-60%
    "BLUE": 0.0,  # Neutral: -500 to +500 MW
    "GREEN_NEG": -1.0,  # Surplus 500MW-60%
    "YELLOW_NEG": -1.5,  # Surplus 60-80%
    "RED_NEG": -2.0,  # Surplus ≥80%
}

VALID_SIGNALS = set(SIGNAL_SCORES.keys())


def signal_to_score(signal: str) -> float:
    """
    Convert a categorical signal to its numeric score.

    Args:
        signal: Signal string (e.g., "BLUE", "GREEN_POS", "RED_NEG")

    Returns:
        Numeric score (-2.0 to +2.0)

    Raises:
        ValueError: If signal is not recognized
    """
    signal_upper = signal.upper().strip()
    if signal_upper not in SIGNAL_SCORES:
        raise ValueError(
            f"Unknown signal: {signal}. Valid signals: {sorted(VALID_SIGNALS)}"
        )
    return SIGNAL_SCORES[signal_upper]


def is_valid_signal(signal: str) -> bool:
    """Check if a signal string is valid."""
    return signal.upper().strip() in SIGNAL_SCORES
