import os
import runpy
from pathlib import Path

from setuptools import setup
from setuptools.command.bdist_wheel import bdist_wheel
from setuptools.dist import Distribution

PACKAGE_ROOT = Path(__file__).parent
NATIVE_CONFIG = runpy.run_path(str(PACKAGE_ROOT / "aidlab" / "_native.py"))
NATIVE_TARGETS = NATIVE_CONFIG["NATIVE_TARGETS"]
native_target_key = NATIVE_CONFIG["native_target_key"]


def selected_native_target():
    target_key = os.environ.get("AIDLAB_WHEEL_TARGET") or native_target_key()
    try:
        return target_key, NATIVE_TARGETS[target_key]
    except KeyError as error:
        supported = ", ".join(sorted(NATIVE_TARGETS))
        raise RuntimeError(f"Unsupported AIDLAB_WHEEL_TARGET={target_key!r}; expected one of: {supported}") from error


NATIVE_TARGET_KEY, NATIVE_TARGET = selected_native_target()


class PlatformBinaryDistribution(Distribution):
    """Install package data into platlib because it contains a native library."""

    def has_ext_modules(self):
        return True


class PlatformBinaryWheel(bdist_wheel):
    """Build a Python-ABI-independent wheel containing one platform binary."""

    def finalize_options(self):
        super().finalize_options()
        self.root_is_pure = False

        library_path = PACKAGE_ROOT / "aidlab" / NATIVE_TARGET["library"]
        if not library_path.is_file():
            raise RuntimeError(f"Missing native library for {NATIVE_TARGET_KEY}: {library_path}")

    def get_tag(self):
        return "py3", "none", NATIVE_TARGET["wheel_platform"]


setup(
    package_data={"aidlab": [NATIVE_TARGET["library"], "py.typed"]},
    cmdclass={"bdist_wheel": PlatformBinaryWheel},
    distclass=PlatformBinaryDistribution,
)
