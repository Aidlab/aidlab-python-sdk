"""
Created by Jakub Domaszewicz
"""

from enum import IntEnum


class EventType(IntEnum):
    """Events to report; list them in the events of collect."""

    WEAR_STATE = 0
    """WearStateEvent: the wear state of the chest electrodes."""
    PRESSURE_WEAR_STATE = 1
    """PressureWearStateEvent: the wear state of the nasal cannula (Aidmed One)."""
    USER = 2
    """UserEvent: moments the wearer marked."""
    EXERCISE = 3
    """ExerciseEvent: exercises the SDK detected."""
    ACTIVITY = 4
    """ActivityEvent: activity periods."""
    ECG = 5
    """ECGEvent: beats, rhythm and noise periods."""
    SLEEP = 6
    """SleepEvent: the stages of a night."""
