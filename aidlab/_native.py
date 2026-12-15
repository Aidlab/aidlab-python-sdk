"""Native Aidlab SDK library selection shared by runtime and packaging."""

from __future__ import annotations

import platform
import sys
from typing import TypedDict


class NativeTarget(TypedDict):
    library: str
    wheel_platform: str


NATIVE_TARGETS: dict[str, NativeTarget] = {
    "linux-x86_64": {
        "library": "aidlabsdk-linux-gnu.so",
        "wheel_platform": "linux_x86_64",
    },
    "linux-aarch64": {
        "library": "aidlabsdk-linux-gnu-aarch64.so",
        "wheel_platform": "linux_aarch64",
    },
    "linux-armv7l": {
        "library": "aidlabsdk-linux-gnueabihf.so",
        "wheel_platform": "linux_armv7l",
    },
    "macos-universal2": {
        "library": "aidlabsdk.dylib",
        "wheel_platform": "macosx_11_0_universal2",
    },
    "windows-x86_64": {
        "library": "aidlabsdk.dll",
        "wheel_platform": "win_amd64",
    },
}


def native_target_key(system_platform: str | None = None, machine: str | None = None) -> str:
    """Return the distribution target for the current host."""
    current_platform = (system_platform or sys.platform).lower()
    current_machine = (machine or platform.machine()).lower()

    if current_platform.startswith("linux"):
        if current_machine in {"x86_64", "amd64"}:
            return "linux-x86_64"
        if current_machine in {"aarch64", "arm64"}:
            return "linux-aarch64"
        if current_machine in {"armv6l", "armv7l"}:
            return "linux-armv7l"
        raise RuntimeError(f"Unsupported Linux architecture: {current_machine}")

    if current_platform == "darwin":
        return "macos-universal2"
    if current_platform == "win32":
        if current_machine in {"x86_64", "amd64"}:
            return "windows-x86_64"
        raise RuntimeError(f"Unsupported Windows architecture: {current_machine}")
    raise RuntimeError(f"Unsupported operating system: {current_platform}")


def native_library_name(system_platform: str | None = None, machine: str | None = None) -> str:
    """Return the packaged library filename for the requested host."""
    return NATIVE_TARGETS[native_target_key(system_platform, machine)]["library"]
