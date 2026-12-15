"""
Created by Jakub Domaszewicz
"""

from dataclasses import dataclass

from ._activity_type import ActivityType
from ._ecg_rhythm import ECGRhythm
from ._exercise import Exercise
from ._sleep_period import SleepPeriod
from ._wear_state import WearState


@dataclass(frozen=True, kw_only=True)
class DeviceEvent:
    """Details of an event that happened at a moment or over a period.

    Use `Period.id` to match updates: the closing report of a period (with `Period.end_ms`) replaces its open report,
    and a synchronized copy (`Acquisition.SYNC`) replaces the live one. A period may stay open, for example after a
    power loss.
    """

    confidence: float | None = None
    """From 0 to 1, or None when the detector reports none."""


@dataclass(frozen=True, kw_only=True)
class WearStateEvent(DeviceEvent):
    """The wear state of the chest electrodes changed."""

    wear_state: WearState


@dataclass(frozen=True, kw_only=True)
class PressureWearStateEvent(DeviceEvent):
    """The wear state of the nasal cannula (Aidmed One) changed."""

    wear_state: WearState


@dataclass(frozen=True, kw_only=True)
class UserEvent(DeviceEvent):
    """The wearer marked a moment, for example with the device button."""


@dataclass(frozen=True, kw_only=True)
class ExerciseEvent(DeviceEvent):
    """The SDK detected an exercise: a repetition, or a plank over a period."""

    exercise: Exercise


@dataclass(frozen=True, kw_only=True)
class ActivityEvent(DeviceEvent):
    """The wearer was doing an activity over a period."""

    activity: ActivityType


@dataclass(frozen=True, kw_only=True)
class ECGEvent(DeviceEvent):
    """One WFDB annotation of the device's ECG analysis.

    A beat is a moment at its R peak, with the probability of its class as `confidence`. A rhythm or noise change is a
    period, reported once it ends.
    """

    anntyp: int
    """WFDB anntyp: beats 1 N, 5 V, 9 S and 13 Q; 16 isolated artifact (`|`); 28 rhythm, with the rhythm in `aux`; 14
    noise."""
    subtyp: int
    """WFDB subtyp. For noise, its high four bits mark unreadable signals and its low four bits noisy ones."""
    aux: str | None
    """WFDB aux, for example "(AFIB", or None."""
    rhythm: ECGRhythm | None
    """The rhythm of a rhythm or noise annotation, or None for any other annotation."""
    model_version: str | None
    """Version of the analysis model, "major.minor.revision", or None."""


@dataclass(frozen=True, kw_only=True)
class SleepEvent(DeviceEvent):
    """A period of a night analyzed by the device.

    Periods are reported during the night once the night is sure: a stage period about 12 minutes after its end, and
    an awake period once sleep returns. A night is its periods: sleep onset is the start of its first period and the
    final wake is the end of its last.
    """

    period: SleepPeriod
    model_version: str | None
    """Version of the analysis model, "major.minor.revision", or None."""
