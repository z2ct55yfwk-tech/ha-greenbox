"""Connects to the GreenBox briefly, reads all registers, and sends commands.

The box accepts only one BLE connection at a time, so we never stay connected:
otherwise the phone app could no longer reach it.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta
import logging

from bleak_retry_connector import BleakClientWithServiceCache, establish_connection

from homeassistant.components import bluetooth
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed
from homeassistant.util import dt as dt_util

from .protocol import CHANNELS, CHAR_REGISTERS, REG_STATUS, REG_WATER, build_frame, parse_frame

_LOGGER = logging.getLogger(__name__)

UPDATE_INTERVAL = timedelta(minutes=1)
READ_TIMEOUT = 8.0
MAX_READ_ATTEMPTS = 3
READ_RETRY_DELAY = 2.0
REQUIRED = (REG_STATUS, REG_WATER, *CHANNELS)


class IncompleteData(UpdateFailed):
    """The box replied, but the current session did not yield all required registers."""


def notification_loop_missing(counts: dict[str, int]) -> bool:
    """True if the box is connected and talking, but not cycling through its registers.

    After a power cut the box usually sends a few registers once each, without O, and then
    stays quiet until register O is written (light switched in the app, at the
    device or over BLE). With a running loop every register, O included, arrives
    10-12 times within READ_TIMEOUT, so a single repeat or a single O rules this
    state out for this connection. An isolated O=3 has also been observed with
    the light dark after a power cut; do not broaden the wake criterion on that
    evidence alone, since a noisy but working link must not be switched off.
    Incomplete or empty reads are retried on a new connection instead.
    """
    return bool(counts) and REG_STATUS not in counts and max(counts.values()) <= 1

type GreenBoxConfigEntry = ConfigEntry[GreenBoxCoordinator]


class WakeEvidence:
    """Evidence from independent connections within one polling cycle only."""

    def __init__(self) -> None:
        self.samples = 0
        self.dark_channels: set[str] = set()
        self.blocked = False

    def observe(self, registers: dict[str, int], counts: dict[str, int]) -> bool:
        """Require two stalled sessions and all three LED channels seen at zero."""
        if self.blocked or not counts:
            return False
        if not notification_loop_missing(counts) or any(registers.get(c, 0) for c in CHANNELS):
            self.blocked = True
            return False
        self.samples += 1
        self.dark_channels.update(c for c in CHANNELS if registers.get(c) == 0)
        return self.samples >= 2 and self.dark_channels.issuperset(CHANNELS)


class GreenBoxCoordinator(DataUpdateCoordinator[dict[str, int]]):
    def __init__(self, hass: HomeAssistant, entry: GreenBoxConfigEntry, address: str) -> None:
        super().__init__(
            hass, _LOGGER, config_entry=entry, name=f"GreenBox {address}", update_interval=UPDATE_INTERVAL
        )
        self.address = address
        self._lock = asyncio.Lock()
        # When the notification loop was last restarted (see _wake); shown by a diagnostic sensor
        # so that automations can tell "light off after a power cut" from "switched off by someone".
        self.last_wake: datetime | None = None
        self._write_generation = 0

    async def _async_update_data(self) -> dict[str, int]:
        try:
            evidence = WakeEvidence()
            generation = self._write_generation
            for attempt in range(1, MAX_READ_ATTEMPTS + 1):
                try:
                    # A reconnect can expose a different subset of registers.
                    # Do not publish partial/stale state or wait another full
                    # polling interval just because the first read was incomplete.
                    return await self._session([], evidence=evidence, generation=generation)
                except IncompleteData as err:
                    if attempt == MAX_READ_ATTEMPTS:
                        raise
                    _LOGGER.debug(
                        "GreenBox %s incomplete read (%d/%d): %s; reconnecting in %.1f s",
                        self.address, attempt, MAX_READ_ATTEMPTS, err, READ_RETRY_DELAY,
                    )
                    await asyncio.sleep(READ_RETRY_DELAY)
        except Exception as err:  # noqa: BLE001 - BLE errors come in many shapes
            raise UpdateFailed(f"GreenBox not reachable: {err}") from err

    async def async_write(self, values: dict[str, int]) -> None:
        """Write registers (status last), then refresh state from the box's echo."""
        frames = [build_frame(reg, val) for reg, val in values.items() if reg != REG_STATUS]
        if REG_STATUS in values:
            frames.append(build_frame(REG_STATUS, values[REG_STATUS]))
        # A failed readback must never issue an unsolicited O=0 after an explicit
        # write (especially O=1), or resend a command whose outcome is unknown.
        self._write_generation += 1
        try:
            self.async_set_updated_data(await self._session(frames))
        finally:
            self._write_generation += 1

    async def _session(
        self, frames: list[bytes], *, evidence: WakeEvidence | None = None, generation: int = -1
    ) -> dict[str, int]:
        async with self._lock:
            registers: dict[str, int] = {}
            counts: dict[str, int] = {}
            done = asyncio.Event()
            sent = not frames

            def on_notify(_char, data: bytearray) -> None:
                parsed = parse_frame(bytes(data))
                if parsed is None:
                    return
                registers[parsed[0]] = parsed[1]
                counts[parsed[0]] = counts.get(parsed[0], 0) + 1
                # After a write, only trust values reported after the write went out.
                if sent and all(r in registers for r in REQUIRED) and len(registers) >= 12:
                    done.set()

            # Keep the lock across both subscription attempts. No command has
            # been sent yet. Isolate late packets from the abandoned connection.
            active = None
            for attempt in range(2):
                device = bluetooth.async_ble_device_from_address(self.hass, self.address, connectable=True)
                if device is None:
                    raise UpdateFailed("GreenBox not in Bluetooth range")
                client = await establish_connection(BleakClientWithServiceCache, device, device.name or "GreenBox")
                active = object()

                def receive(char, data, token=active):
                    if token is active:
                        on_notify(char, data)

                subscribed = False
                try:
                    await client.start_notify(CHAR_REGISTERS, receive)
                    subscribed = True
                    break
                except Exception:  # noqa: BLE001 - proxy and native BLE backends raise different errors
                    if attempt:
                        raise
                    if evidence is not None:
                        evidence.blocked = True
                    _LOGGER.debug("GreenBox %s notification setup failed, retrying once", self.address, exc_info=True)
                finally:
                    if not subscribed:
                        active = None
                        await client.disconnect()
                registers.clear()
                counts.clear()
                done.clear()
                await asyncio.sleep(READ_RETRY_DELAY)

            try:
                for frame in frames:
                    await client.write_gatt_char(CHAR_REGISTERS, frame, response=False)
                if frames:
                    registers.clear()
                    counts.clear()
                    sent = True
                try:
                    await asyncio.wait_for(done.wait(), READ_TIMEOUT)
                except TimeoutError:
                    if (
                        evidence is not None
                        and not frames
                        and not evidence.blocked
                        and generation == self._write_generation
                    ):
                        if not client.is_connected:
                            evidence.blocked = True
                        elif evidence.samples and notification_loop_missing(counts):
                            # On a confirming connection, allow time for late status or repeats.
                            try:
                                await asyncio.wait_for(done.wait(), READ_TIMEOUT)
                            except TimeoutError:
                                if (
                                    client.is_connected
                                    and generation == self._write_generation
                                    and evidence.observe(registers, counts)
                                ):
                                    evidence.blocked = True
                                    await self._wake(client, registers, counts, done)
                                elif not client.is_connected:
                                    evidence.blocked = True
                        else:
                            evidence.observe(registers, counts)
                    if not all(r in registers for r in REQUIRED):
                        raise IncompleteData(f"Incomplete data from GreenBox: {registers}") from None
            finally:
                active = None
                await client.disconnect()
            return registers

    async def _wake(
        self, client, registers: dict[str, int], counts: dict[str, int], done: asyncio.Event
    ) -> None:
        """Restart the box's notification loop by writing O=0 (light off) once.

        Writing O is what restarts the loop; the value written is always "off", so the
        wake-up can never switch the light on (e.g. when the dark period began during
        the power cut). A box coming back from a power cut starts dark with all LED
        channels at 0, so this does not change what is visible. Values the box sends
        in this state are not reliable (O=3 was seen while the light was dark), so they
        are not used. Whoever controls the light (app, automation) switches it on again.
        """
        _LOGGER.warning(
            "GreenBox %s stalled on multiple connections with all LED channels observed at zero (%s), "
            "as after a power cut; writing O=0 (light off) once to restart it",
            self.address,
            ", ".join(sorted(counts)),
        )
        await client.write_gatt_char(CHAR_REGISTERS, build_frame(REG_STATUS, 0), response=False)
        self.last_wake = dt_util.utcnow()
        # Discard everything from before the wake. In particular, O=3 and stale
        # channel values from the incomplete stream must not be mixed into the
        # fresh state. If this read is still incomplete, the next connection
        # retries without sending another wake in this update cycle.
        registers.clear()
        counts.clear()
        done.clear()
        try:
            await asyncio.wait_for(done.wait(), READ_TIMEOUT)
        except TimeoutError:
            _LOGGER.warning("GreenBox %s: notification loop did not start after writing O", self.address)

