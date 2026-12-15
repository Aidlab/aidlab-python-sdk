"""Errors raised by SDK operations and published asynchronously by a device."""

from enum import Enum, auto


class AidlabError(Exception):
    """Base for operation failures and asynchronous SDK errors."""

    @property
    def message(self) -> str:
        return str(self)


class TransportError(AidlabError, ConnectionError):
    """The Bluetooth link failed."""


class ProtocolViolationError(AidlabError):
    """The device sent data that breaks the protocol."""


class NotConnectedError(AidlabError):
    """The operation requires an active connection."""


class AlreadyConnectedError(AidlabError):
    """A connection to this device is already active or pending."""


class DisconnectedError(TransportError):
    """The link ended while an operation was pending."""


class InvalidDataError(AidlabError, ValueError):
    """A device packet or metadata field could not be decoded."""


class InvalidArgumentError(AidlabError, ValueError):
    """Invalid argument supplied by the caller."""


class UnsupportedError(AidlabError, ValueError):
    """The firmware or device does not support this operation."""


class UnsupportedFirmwareError(UnsupportedError):
    def __init__(self, revision: str):
        self.revision = revision
        super().__init__(f"Unsupported firmware revision {revision!r}")


class FrameRejectedError(AidlabError):
    def __init__(self, nak_code: int):
        self.nak_code = nak_code
        super().__init__(f"Device rejected the frame with NAK code {nak_code}")


class TimeoutStage(Enum):
    """What the SDK waited for when an operation timed out."""

    FRAME_CONFIRMATION = auto()
    """A missing frame acknowledgment ends the session."""
    COMMAND = auto()
    """The command may still have been executed."""
    PROCESS_EXIT = auto()
    """The device did not confirm termination in time."""


class AidlabTimeoutError(AidlabError, TimeoutError):
    def __init__(self, stage: TimeoutStage, message: str):
        self.stage = stage
        super().__init__(message)


class PayloadTooLargeError(InvalidArgumentError):
    def __init__(self, max_bytes: int):
        self.max_bytes = max_bytes
        super().__init__(f"Payload exceeds {max_bytes} bytes")
