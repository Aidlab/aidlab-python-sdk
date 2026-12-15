"""Typed readings and the streams that deliver them on the SDK event loop."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum, auto
from typing import Generic, Protocol, TypeVar

from ._aidlab_error import InvalidArgumentError
from ._body_position import BodyPosition

T = TypeVar("T")


class Acquisition(Enum):
    """Whether a reading arrived live or through synchronization."""

    LIVE = auto()
    SYNC = auto()


class TimeOrigin(Enum):
    """Whose clock stamped a reading."""

    DEVICE = auto()
    HOST = auto()


@dataclass(frozen=True, slots=True)
class Reading:
    device_id: str
    timestamp_ms: int
    acquisition: Acquisition
    time_origin: TimeOrigin


@dataclass(frozen=True, slots=True)
class HeartRate(Reading):
    bpm: int


@dataclass(frozen=True, slots=True)
class OxygenSaturation(Reading):
    percent: float


@dataclass(frozen=True, slots=True)
class Plethysmogram(Reading):
    amplitude_raw: int


@dataclass(frozen=True, slots=True)
class ECGSample(Reading):
    volts: float


@dataclass(frozen=True, slots=True)
class Acceleration(Reading):
    x_g: float
    y_g: float
    z_g: float


@dataclass(frozen=True, slots=True)
class Quaternion(Reading):
    w: float
    x: float
    y: float
    z: float


@dataclass(frozen=True, slots=True)
class GPSFix(Reading):
    latitude_degrees: float
    longitude_degrees: float
    altitude_meters: float
    speed_meters_per_second: float
    heading_degrees: float
    hdop: float


@dataclass(frozen=True, slots=True)
class Respiration(Reading):
    ohms: float


@dataclass(frozen=True, slots=True)
class SkinTemperature(Reading):
    celsius: float


@dataclass(frozen=True, slots=True)
class Steps(Reading):
    count: int


@dataclass(frozen=True, slots=True)
class RRInterval(Reading):
    milliseconds: int


@dataclass(frozen=True, slots=True)
class SoundVolume(Reading):
    raw: int


@dataclass(frozen=True, slots=True)
class NasalPressure(Reading):
    raw: int


@dataclass(frozen=True, slots=True)
class RespirationRate(Reading):
    breaths_per_minute: int


@dataclass(frozen=True, slots=True)
class BodyPositionSample(Reading):
    position: BodyPosition


@dataclass(frozen=True, slots=True)
class EDA(Reading):
    microsiemens: float


@dataclass(frozen=True, slots=True)
class Gyroscope(Reading):
    x_dps: float
    y_dps: float
    z_dps: float


@dataclass(frozen=True, slots=True)
class Magnetometer(Reading):
    x_microtesla: float
    y_microtesla: float
    z_microtesla: float


@dataclass(frozen=True, slots=True)
class Orientation(Reading):
    roll_degrees: float
    pitch_degrees: float
    yaw_degrees: float


@dataclass(frozen=True, slots=True)
class SignalQuality(Reading):
    raw: int


class _Acquired(Protocol):
    @property
    def acquisition(self) -> Acquisition: ...


R = TypeVar("R", bound=_Acquired)


@dataclass(frozen=True, slots=True)
class Subscription:
    cancel: Callable[[], None]


class Stream(Generic[T]):
    def __init__(self) -> None:
        self._listeners: dict[object, Callable[[T], None]] = {}

    def subscribe(self, callback: Callable[[T], None]) -> Subscription:
        key = object()
        self._listeners[key] = callback

        def cancel() -> None:
            self._listeners.pop(key, None)

        return Subscription(cancel)

    def _emit(self, item: T) -> None:
        # A listener can unsubscribe while handling a sample.
        for key in tuple(self._listeners):
            if key in self._listeners:
                try:
                    self._listeners[key](item)
                except Exception:
                    logging.getLogger(__name__).exception("Subscriber failed for %s", type(item).__name__)


class ReadingStream(Stream[R]):
    def subscribe(self, callback: Callable[[R], None], *, acquisition: Acquisition | None = None) -> Subscription:
        if acquisition is None:
            return super().subscribe(callback)
        if not isinstance(acquisition, Acquisition):
            raise InvalidArgumentError(f"Expected an Acquisition, got {acquisition!r}")

        def filtered(item: R) -> None:
            if item.acquisition == acquisition:
                callback(item)

        return super().subscribe(filtered)


class AidlabMeasurements:
    def __init__(self) -> None:
        self.heart_rate = ReadingStream[HeartRate]()
        self.ecg = ReadingStream[ECGSample]()
        self.respiration = ReadingStream[Respiration]()
        self.skin_temperature = ReadingStream[SkinTemperature]()
        self.steps = ReadingStream[Steps]()
        self.rr = ReadingStream[RRInterval]()
        self.sound_volume = ReadingStream[SoundVolume]()
        self.pressure = ReadingStream[NasalPressure]()
        self.respiration_rate = ReadingStream[RespirationRate]()
        self.body_position = ReadingStream[BodyPositionSample]()
        self.eda = ReadingStream[EDA]()
        self.gyroscope = ReadingStream[Gyroscope]()
        self.magnetometer = ReadingStream[Magnetometer]()
        self.orientation = ReadingStream[Orientation]()
        self.signal_quality = ReadingStream[SignalQuality]()
        self.accelerometer = ReadingStream[Acceleration]()
        self.quaternion = ReadingStream[Quaternion]()
        self.gps = ReadingStream[GPSFix]()
