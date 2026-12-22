"""Offline regression tests for GreenBox power-loss recovery (Python 3.12+)."""
import asyncio
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch, MagicMock

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import importlib.util
import types


def load_module(name):
    path = ROOT / "custom_components" / "greenbox" / (name + ".py")
    spec = importlib.util.spec_from_file_location("offline_greenbox." + name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


class CoordinatorBase:
    def __class_getitem__(cls, key):
        return cls

    def async_set_updated_data(self, data):
        self.data = data


with patch.dict(sys.modules, {"offline_greenbox": types.ModuleType("offline_greenbox")}):
    for name in ("bleak_retry_connector", "homeassistant.components", "homeassistant.config_entries",
                 "homeassistant.core", "homeassistant.helpers.update_coordinator", "homeassistant.util"):
        sys.modules[name] = MagicMock()
    helpers = sys.modules["homeassistant.helpers.update_coordinator"]
    helpers.DataUpdateCoordinator = CoordinatorBase
    helpers.UpdateFailed = RuntimeError
    protocol = load_module("protocol")
    module = load_module("coordinator")

DARK = [("1", 0), ("2", 0), ("3", 0)]
FULL = DARK + [(c, 0) for c in "OWDSdsTfr"]


class Recovery(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.box = object.__new__(module.GreenBoxCoordinator)
        self.box.hass = None
        self.box.address = "test"
        self.box._lock = asyncio.Lock()
        self.box._write_generation = 0
        self.box.last_wake = None
        self.writes = []
        self.disconnects = 0
        self.sessions = []
        self.reply = FULL
        module.READ_TIMEOUT = 0.005
        module.READ_RETRY_DELAY = 0
        module.establish_connection = self.connect

    async def connect(self, *args):
        sample = self.sessions.pop(0)
        client = SimpleNamespace(is_connected=True)

        def emit(pairs):
            for key, value in pairs:
                client.callback(None, protocol.build_frame(key, value))

        async def start(char, callback):
            client.callback = callback
            if isinstance(sample, BaseException):
                emit(DARK)
                self.late = emit
                raise sample
            if hasattr(self, "late"):
                self.late(FULL)
            emit(sample)
            if self.sessions and self.sessions[0] == "manual":
                self.sessions.pop(0)
                self.box._write_generation += 1

        async def write(char, frame, response):
            self.writes.append(protocol.parse_frame(frame))
            asyncio.get_running_loop().call_soon(emit, self.reply)

        async def disconnect():
            self.disconnects += 1
            client.is_connected = False

        client.start_notify = start
        client.write_gatt_char = write
        client.disconnect = disconnect
        return client

    async def test_retry_subscription(self):
        self.sessions = [RuntimeError("GATT 133"), FULL]
        self.assertEqual((await self.box._async_update_data())["O"], 0)
        self.assertEqual(self.disconnects, 2)
        self.assertEqual(self.writes, [])

    async def test_retry_before_command_only(self):
        self.sessions = [OSError("lost link"), []]
        await self.box.async_write({"O": 1})
        self.assertEqual(self.writes, [("O", 1)])
        self.assertEqual(self.disconnects, 2)

    async def test_subscription_limit(self):
        self.sessions = [OSError(), OSError()]
        with self.assertRaises(OSError):
            await self.box.async_write({"O": 1})
        self.assertEqual(self.writes, [])
        self.assertEqual(self.disconnects, 2)

    async def test_no_wake_after_failed_subscription_or_late_data(self):
        self.sessions = [OSError(), DARK, DARK, DARK]
        with self.assertRaises(RuntimeError):
            await self.box._async_update_data()
        self.assertEqual(self.writes, [])

    async def test_cancel_during_subscription(self):
        self.sessions = [asyncio.CancelledError()]
        with self.assertRaises(asyncio.CancelledError):
            await self.box._async_update_data()
        self.assertEqual(self.disconnects, 1)
        self.assertEqual(self.writes, [])

    async def test_noisy_reads(self):
        for first in ([], DARK, [("2", 0)], [("O", 3)], DARK + DARK):
            with self.subTest(first=first):
                self.sessions = [first, FULL]
                await self.box._async_update_data()
                self.assertEqual(self.writes, [])

    async def test_inconclusive(self):
        for samples in (([("2", 0)],) * 3, ([], [], []), (DARK, [], []),
                        ([("1", 20)], DARK, DARK), (DARK, [("O", 0)], DARK),
                        (DARK, DARK * 2, DARK), (DARK, "manual", DARK, DARK)):
            with self.subTest(samples=samples):
                self.sessions = list(samples)
                with self.assertRaises(RuntimeError):
                    await self.box._async_update_data()
                self.assertEqual(self.writes, [])

    async def test_power_cut(self):
        self.sessions = [DARK[:1], DARK[1:]]
        self.assertEqual((await self.box._async_update_data())["O"], 0)
        self.assertEqual(self.writes, [("O", 0)])
        self.assertIsNotNone(self.box.last_wake)

    async def test_no_duplicate_wake(self):
        self.sessions = [DARK] * 3
        self.reply = []
        with self.assertRaises(RuntimeError):
            await self.box._async_update_data()
        self.assertEqual(self.writes, [("O", 0)])

    async def test_failed_write_echo(self):
        self.sessions = [[]]
        self.reply = DARK
        with self.assertRaises(module.IncompleteData):
            await self.box.async_write({"O": 1})
        self.assertEqual(self.writes, [("O", 1)])


if __name__ == "__main__":
    unittest.main()

