import unittest

from aidlab._native import native_library_name, native_target_key


class NativeTargetTest(unittest.TestCase):
    def test_linux_x86_64(self):
        self.assertEqual(native_target_key("linux", "x86_64"), "linux-x86_64")
        self.assertEqual(native_library_name("linux", "amd64"), "aidlabsdk-linux-gnu.so")

    def test_linux_aarch64(self):
        self.assertEqual(native_target_key("linux", "aarch64"), "linux-aarch64")
        self.assertEqual(native_library_name("linux", "arm64"), "aidlabsdk-linux-gnu-aarch64.so")

    def test_linux_armv7(self):
        self.assertEqual(native_target_key("linux", "armv7l"), "linux-armv7l")
        self.assertEqual(native_library_name("linux", "armv6l"), "aidlabsdk-linux-gnueabihf.so")

    def test_macos_universal2(self):
        self.assertEqual(native_target_key("darwin", "arm64"), "macos-universal2")
        self.assertEqual(native_library_name("darwin", "x86_64"), "aidlabsdk.dylib")

    def test_windows_x86_64(self):
        self.assertEqual(native_target_key("win32", "amd64"), "windows-x86_64")
        self.assertEqual(native_library_name("win32", "amd64"), "aidlabsdk.dll")

    def test_unsupported_windows_architecture(self):
        with self.assertRaisesRegex(RuntimeError, "Unsupported Windows architecture: arm64"):
            native_target_key("win32", "ARM64")

    def test_unsupported_linux_architecture(self):
        with self.assertRaisesRegex(RuntimeError, "Unsupported Linux architecture: riscv64"):
            native_target_key("linux", "riscv64")

    def test_unsupported_operating_system(self):
        with self.assertRaisesRegex(RuntimeError, "Unsupported operating system: freebsd"):
            native_target_key("freebsd", "x86_64")


if __name__ == "__main__":
    unittest.main()
