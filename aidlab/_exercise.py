"""
Created by Jakub Domaszewicz
"""

from enum import IntEnum


class Exercise(IntEnum):
    """Bodyweight exercises that the device detects."""

    PUSH_UP = 0
    JUMP = 1
    SIT_UP = 2
    BURPEE = 3
    PULL_UP = 4
    SQUAT = 5
    PLANK = 6
