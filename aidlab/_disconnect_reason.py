"""
Created by Jakub Domaszewicz
"""

from enum import IntEnum


class DisconnectReason(IntEnum):
    """
    Describes why the device connection was terminated.

    TIMEOUT: the device did not confirm a frame in time, so the SDK ended the session.
    DEVICE_DISCONNECTED: the link dropped.
    APP_DISCONNECTED: the app called disconnect().
    UNKNOWN_ERROR: the SDK ended the session after a failed write, a protocol error or a failed stream.
    """

    TIMEOUT = 0
    DEVICE_DISCONNECTED = 1
    APP_DISCONNECTED = 2
    UNKNOWN_ERROR = 4
