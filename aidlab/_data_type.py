"""
Created by Szymon Gesicki on 07.11.2021.
"""

from enum import IntEnum


class DataType(IntEnum):
    """
    Data types that can be received from Aidlab and Aidmed One.
    See the documentation to learn more about each data type.
    RESERVED_* members only keep the bit positions of retired data types.
    """

    ECG = 0
    RESPIRATION = 1
    SKIN_TEMPERATURE = 2
    MOTION = 3
    RESERVED_0 = 4  # Was BATTERY. Enabled by default since SDK 1.6.0
    RESERVED_3 = 5  # Was ACTIVITY. Collect sets it for EventType.ACTIVITY.
    ORIENTATION = 6
    STEPS = 7
    HEART_RATE = 8
    RESERVED_1 = 9  # Was HEALTH_THERMOMETHER. No longer in use. Use SKIN_TEMPERATURE instead.
    SOUND_VOLUME = 10
    RR = 11
    PRESSURE = 12  # Aidmed One only, since firmware 3.2.23.
    RESERVED_2 = 13  # Was SOUND_FEATURES. No longer in use.
    RESPIRATION_RATE = 14
    BODY_POSITION = 15
    EDA = 16
    GPS = 17
