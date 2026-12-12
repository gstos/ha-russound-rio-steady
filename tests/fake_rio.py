"""A small simulated Russound RIO controller for tests.

It speaks enough of the RIO protocol (VERSION, GET, SET, WATCH, EVENT) to run the
client's setup, commands and reconnects, and it can misbehave like a slow or
noisy controller: drop replies and send stray error lines.
"""

from __future__ import annotations

import asyncio
import random
import re
import time

CMD_SET = re.compile(r'^SET (\S+)\.(\w+)="(.*)"$')


def default_state(zones: int = 3, sources: int = 2) -> dict[str, dict[str, str]]:
    state: dict[str, dict[str, str]] = {
        "C[1]": {
            "type": "MCA-C5",
            "macAddress": "00:21:C7:00:00:01",
            "firmwareVersion": "07.04.00",
        }
    }
    for s in range(1, sources + 1):
        state[f"S[{s}]"] = {"name": f"Source {s}", "type": "Amplifier"}
    for z in range(1, zones + 1):
        dev = f"C[1].Z[{z}]"
        state[dev] = {
            "name": f"Zone {z}",
            "status": "OFF",
            "volume": "10",
            "mute": "OFF",
            "currentSource": "1",
            "bass": "0",
            "treble": "0",
            "balance": "0",
            "loudness": "OFF",
            "turnOnVolume": "20",
            "partyMode": "OFF",
        }
        for s in range(1, sources + 1):
            state[f"{dev}.S[{s}]"] = {"enabled": "TRUE"}
    return state


class FakeRio:
    """Simulated controller listening on 127.0.0.1."""

    def __init__(self, drop: float = 0.0, junk: float = 0.0, seed: int = 7) -> None:
        self.state = default_state()
        self.drop = drop
        self.junk = junk
        self.rand = random.Random(seed)
        self.server: asyncio.Server | None = None
        self.port = 0
        self.clients: dict[asyncio.StreamWriter, set[str]] = {}
        self.commands: list[str] = []
        self.silent_until = 0.0

    async def start(self) -> None:
        self.server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        self.cut()
        if self.server:
            self.server.close()
            await self.server.wait_closed()

    def cut(self) -> None:
        """Drop every open connection (like a serial bridge losing its link)."""
        for writer in list(self.clients):
            writer.close()
        self.clients.clear()

    def reboot(self, silence: float = 0.0) -> None:
        """Reboot behind a serial bridge: the TCP links stay up, but every zone
        goes back to its power-on state, all WATCH subscriptions are lost and
        nothing is answered for ``silence`` seconds."""
        self.state = default_state()
        for watches in self.clients.values():
            watches.clear()
        self.silent_until = time.monotonic() + silence

    def watch_count(self) -> int:
        return sum(len(w) for w in self.clients.values())

    # -- simulated outside control (keypad, Russound app) --------------------

    def external_change(self, device: str, key: str, value: str) -> None:
        self.state[device][key] = value
        self._notify(device, key)

    # -- protocol -------------------------------------------------------------

    def _send(self, writer: asyncio.StreamWriter, line: str, reply: bool = True) -> None:
        if writer.is_closing() or time.monotonic() < self.silent_until:
            return
        if self.rand.random() < self.junk:
            writer.write(b"E Command not found: +illegal-characters\r\n")
        if reply and self.rand.random() < self.drop:
            return
        writer.write(line.encode() + b"\r\n")

    def _notify(self, device: str, key: str) -> None:
        line = f'N {device}.{key}="{self.state[device][key]}"'
        for writer, watches in self.clients.items():
            if device in watches:
                self._send(writer, line, reply=False)

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.clients[writer] = set()
        buffer = b""
        try:
            while chunk := await reader.read(1024):
                buffer += chunk
                while b"\r" in buffer:
                    raw, buffer = buffer.split(b"\r", 1)
                    line = raw.decode().strip()
                    if line:
                        self.commands.append(line)
                        self._command(writer, line)
                await writer.drain()
        except (ConnectionError, OSError):
            pass
        finally:
            self.clients.pop(writer, None)
            writer.close()

    def _command(self, writer: asyncio.StreamWriter, line: str) -> None:
        if line == "VERSION":
            self._send(writer, 'S VERSION="01.08.00"')
        elif line.startswith("GET "):
            device, _, key = line[4:].rpartition(".")
            value = self.state.get(device, {}).get(key)
            if value is None:
                self._send(writer, f"E Invalid key (error near: {line}^)")
            else:
                self._send(writer, f'S {device}.{key}="{value}"')
        elif m := CMD_SET.match(line):
            device, key, value = m.groups()
            if device not in self.state:
                self._send(writer, f"E Invalid key (error near: {line}^)")
                return
            self.state[device][key] = value
            self._send(writer, "S")
            self._notify(device, key)
        elif line.startswith("WATCH "):
            parts = line.split()
            branch, on = parts[1], parts[-1] == "ON"
            if branch != "System" and branch not in self.state:
                self._send(writer, f"E Invalid branch (error near: {line}^)")
                return
            if on:
                self.clients[writer].add(branch)
            else:
                self.clients[writer].discard(branch)
            self._send(writer, "S")
            if on and branch in self.state:
                for key in self.state[branch]:
                    self._send(writer, f'N {branch}.{key}="{self.state[branch][key]}"', reply=False)
        elif line.startswith("EVENT "):
            self._event(writer, line[6:])
        else:
            self._send(writer, "E Command not found")

    def _event(self, writer: asyncio.StreamWriter, body: str) -> None:
        device, _, rest = body.partition("!")
        parts = rest.split()
        zone = self.state.get(device)
        if zone is None or not parts:
            self._send(writer, f"E Invalid event (error near: EVENT {body}^)")
            return
        name, args = parts[0], parts[1:]
        changes: dict[str, str] = {}
        if name == "ZoneOn":
            changes["status"] = "ON"
        elif name == "ZoneOff":
            changes["status"] = "OFF"
        elif name == "ZoneMuteOn":
            changes["mute"] = "ON"
        elif name == "ZoneMuteOff":
            changes["mute"] = "OFF"
        elif name == "SelectSource" and args:
            changes["currentSource"] = args[0]
        elif name == "KeyPress" and args[:1] == ["Volume"] and len(args) > 1:
            changes["volume"] = args[1]
        elif name == "KeyPress" and args[:1] == ["VolumeUp"]:
            changes["volume"] = str(min(50, int(zone["volume"]) + 1))
        elif name == "KeyPress" and args[:1] == ["VolumeDown"]:
            changes["volume"] = str(max(0, int(zone["volume"]) - 1))
        self._send(writer, "S")
        for key, value in changes.items():
            zone[key] = value
            self._notify(device, key)
