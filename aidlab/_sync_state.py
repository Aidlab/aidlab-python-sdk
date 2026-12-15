"""
Created by Jakub Domaszewicz
"""

from enum import IntEnum


class SyncState(IntEnum):
    """
    Synchronization state emitted by the device.
    """

    START = 0
    END = 1
    STOP = 2
    EMPTY = 3
    UNAVAILABLE = 4
