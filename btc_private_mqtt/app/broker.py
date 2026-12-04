"""Embedded MQTT 3.1.1 broker, using aMQTT instead of an OS-level Mosquitto.

No certificate authority, TLS key, or system MQTT service is required.  For
security, the default listener binds to localhost only. Network clients can be
enabled deliberately via MQTT_BIND after arranging VPN/firewall protection.
"""
from __future__ import annotations

import asyncio
import ipaddress
import json
import logging
import os
import secrets
import threading
from dataclasses import dataclass
from pathlib import Path

from argon2 import PasswordHasher

LOG = logging.getLogger("btc-mqtt.broker")
PUBLISHER_USER = "btc_publisher"
DEVICE_USER = "esp32_001"


@dataclass(frozen=True)
class Credentials:
    publisher_password: str
    device_password: str


def load_or_create_credentials(path: Path) -> Credentials:
    """Persist random login secrets across restarts; create file mode 0600."""
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        pass
    else:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump({
                "publisher_password": secrets.token_urlsafe(32),
                "device_password": secrets.token_urlsafe(32),
            }, handle, indent=2)
            handle.write("\n")
        LOG.warning("首次启动：已生成 MQTT 账号密码，保存在 %s；请妥善保存设备密码", path)

    # Secrets must not be readable by other local users.
    if os.name == "posix":
        os.chmod(path, 0o600)
    config = json.loads(path.read_text(encoding="utf-8"))
    try:
        pub = config["publisher_password"]
        device = config["device_password"]
    except (KeyError, TypeError) as exc:
        raise ValueError(f"Malformed credentials file: {path}") from exc
    if not isinstance(pub, str) or not isinstance(device, str) or min(len(pub), len(device)) < 16:
        raise ValueError(f"Insecure or malformed credentials file: {path}")
    if pub == device:
        raise ValueError("Publisher and subscriber passwords must differ")
    return Credentials(pub, device)


def write_hashed_password_file(path: Path, credentials: Credentials) -> None:
    """aMQTT FileAuthPlugin expects an Argon2 password file (not Mosquitto's)."""
    hasher = PasswordHasher()
    path.parent.mkdir(parents=True, exist_ok=True)
    output = f"{PUBLISHER_USER}:{hasher.hash(credentials.publisher_password)}\n" \
             f"{DEVICE_USER}:{hasher.hash(credentials.device_password)}\n"
    # Create a fresh, private file atomically to avoid partial reads.
    tmp = path.with_name(f".{path.name}.{secrets.token_hex(6)}.tmp")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(output)
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def build_broker_config(bind: str, port: int, topic: str, password_file: Path) -> dict:
    """Allow only our publisher to publish, and only our device to subscribe."""
    try:
        if not isinstance(ipaddress.ip_address(bind), ipaddress.IPv4Address):
            raise ValueError("Only IPv4 is supported by MQTT_BIND")
    except ValueError as exc:
        raise ValueError("MQTT_BIND must be an IPv4 address, e.g. 127.0.0.1 or 0.0.0.0") from exc
    if not 1 <= port <= 65535:
        raise ValueError("MQTT_PORT must be in 1..65535")
    if not topic or "#" in topic or "+" in topic or topic.startswith("$"):
        raise ValueError("MQTT_TOPIC must be a non-empty concrete application topic")
    return {
        "listeners": {"default": {"type": "tcp", "bind": f"{bind}:{port}", "max_connections": 100}},
        "plugins": {
            # Do not enable AnonymousAuthPlugin. A client without credentials
            # cannot establish a MQTT session.
            "amqtt.plugins.authentication.FileAuthPlugin": {
                "password_file": str(password_file.resolve()),
            },
            "amqtt.plugins.topic_checking.TopicAccessControlListPlugin": {
                # aMQTT 0.12.2 Config dataclass still names this `acl`.
                # The newer documented `subscribe_acl` is not yet accepted
                # by strict plugin config parsing in that release.
                "acl": {PUBLISHER_USER: [], DEVICE_USER: [topic]},
                "publish_acl": {PUBLISHER_USER: [topic], DEVICE_USER: []},
            },
        },
    }


class EmbeddedBroker:
    """Run the asyncio broker in one thread alongside the existing sync feed."""

    def __init__(self, config: dict):
        self.config = config
        self.ready = threading.Event()
        self.stop_event = threading.Event()
        self._failure: Exception | None = None
        self._thread: threading.Thread | None = None

    def start(self, timeout: float = 15) -> None:
        if self._thread is not None:
            raise RuntimeError("Broker already started")
        self._thread = threading.Thread(target=self._thread_main, name="mqtt-broker", daemon=True)
        self._thread.start()
        if not self.ready.wait(timeout=timeout):
            self.close()
            raise TimeoutError("Timed out starting embedded MQTT broker")
        if self._failure is not None:
            raise RuntimeError("Failed to start embedded MQTT broker") from self._failure

    def _thread_main(self) -> None:
        try:
            asyncio.run(self._serve())
        except Exception as exc:
            self._failure = exc
            LOG.exception("Embedded broker failed")
            self.ready.set()

    async def _serve(self) -> None:
        from amqtt.broker import Broker  # lazy import so feed unit tests stay fast

        broker = Broker(self.config)
        try:
            await broker.start()
            self.ready.set()
            while not self.stop_event.is_set():
                await asyncio.sleep(0.2)
        finally:
            if self.ready.is_set():
                await broker.shutdown()

    def close(self) -> None:
        self.stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=10)
            if self._thread.is_alive():
                LOG.error("Broker thread did not stop within 10 seconds")
