"""Local-only subscriber demo: python -m app.subscribe (no CA certificate)."""
from __future__ import annotations

import json
import os
from pathlib import Path

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

from .broker import DEVICE_USER


def main() -> None:
    load_dotenv()
    db = Path(os.getenv("DATABASE_PATH", "./data/btc.sqlite3"))
    credentials_path = Path(os.getenv("CREDENTIALS_PATH", str(db.parent / "mqtt_credentials.json")))
    data = json.loads(credentials_path.read_text(encoding="utf-8"))
    port = int(os.getenv("MQTT_PORT", "1883"))
    topic = os.getenv("MQTT_TOPIC", "private/btc/1m/latest")
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv311)
    client.username_pw_set(DEVICE_USER, data["device_password"])

    def on_connect(client, userdata, flags, reason_code, properties):
        if reason_code != 0:
            raise RuntimeError(f"MQTT connection refused: {reason_code}")
        print(f"Connected; subscribed to {topic} (Ctrl+C to quit)", flush=True)
        client.subscribe(topic, qos=1)

    def on_message(client, userdata, message):
        print(f"{message.topic}: {message.payload.decode('utf-8', errors='replace')}", flush=True)

    client.on_connect = on_connect
    client.on_message = on_message
    client.connect("127.0.0.1", port, keepalive=60)
    try:
        client.loop_forever()
    except KeyboardInterrupt:
        pass
    finally:
        client.disconnect()


if __name__ == "__main__":
    main()
