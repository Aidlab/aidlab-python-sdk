"""
Created by Jakub Domaszewicz
"""

from __future__ import annotations

from enum import IntEnum


class SleepPeriod(IntEnum):
    """A period of a night analyzed by the device, valued as the stage code the device reports."""

    WAKE = 2
    """Awake, including waking during the night."""
    LIGHT = 3
    DEEP = 4
    REM = 5
    UNKNOWN = -1
    """A period this SDK does not know."""

    @classmethod
    def _missing_(cls, value: object) -> SleepPeriod:
        return cls.UNKNOWN
