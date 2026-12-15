"""
Created by Jakub Domaszewicz
"""

from __future__ import annotations

from enum import IntEnum

from ._aidlab_error import AidlabError


class RejectionReason(IntEnum):
    """Why the device rejected a command."""

    UNKNOWN_COMMAND = 1
    """ENOENT: the device does not know the command."""
    NO_FREE_SLOT = 2
    """EAGAIN: no free process slot."""
    OUT_OF_MEMORY = 3
    """ENOMEM: the device is out of memory."""
    COMMAND_TOO_LONG = 4
    """E2BIG: the command is too long."""
    INVALID_ARGUMENT = 5
    """EINVAL: a running service rejected the arguments."""
    BUSY = 6
    """EBUSY: the command conflicts with the device state, e.g. `sync clear` during a sync."""
    NO_SUCH_PROCESS = 7
    """ESRCH: `kill` found no such process."""
    NOT_PERMITTED = 8
    """EPERM: `kill` is not permitted."""
    NOT_CONNECTED = 9
    """ENOTCONN: no client or a stale session."""
    SHUTTING_DOWN = 10
    """ESHUTDOWN: the process manager is stopping."""
    UNKNOWN = -1
    """The firmware does not report the reason, or this SDK does not know it."""

    @classmethod
    def _missing_(cls, value: object) -> RejectionReason:
        return cls.UNKNOWN


_DESCRIPTIONS = {
    RejectionReason.UNKNOWN_COMMAND: "unknown command",
    RejectionReason.NO_FREE_SLOT: "no free process slot",
    RejectionReason.OUT_OF_MEMORY: "out of memory",
    RejectionReason.COMMAND_TOO_LONG: "command too long",
    RejectionReason.INVALID_ARGUMENT: "invalid arguments",
    RejectionReason.BUSY: "busy",
    RejectionReason.NO_SUCH_PROCESS: "no such process",
    RejectionReason.NOT_PERMITTED: "not permitted",
    RejectionReason.NOT_CONNECTED: "not connected",
    RejectionReason.SHUTTING_DOWN: "shutting down",
    RejectionReason.UNKNOWN: "unknown reason",
}


class CommandRejectedError(AidlabError):
    """The device rejected a command; `reason` tells why. The message reads like the cause, e.g. "sync: busy"."""

    def __init__(self, command: str, reason: RejectionReason):
        super().__init__(f"{command}: {_DESCRIPTIONS[reason]}")
        self.command = command
        self.reason = reason
