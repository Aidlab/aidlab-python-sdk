"""
Created by Jakub Domaszewicz
"""

from enum import Enum, auto


class ECGRhythm(Enum):
    """An ECG rhythm or signal-quality period of the device's ECG analysis."""

    ATRIAL_FIBRILLATION = auto()
    SINUS_BRADYCARDIA = auto()
    NORMAL_SINUS = auto()
    NOISE = auto()
    """Unreadable or noisy signals."""
    UNKNOWN = auto()
    """A rhythm this SDK does not know."""
