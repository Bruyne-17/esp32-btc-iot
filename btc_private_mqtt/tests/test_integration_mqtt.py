"""Real broker/protocol smoke test. Runs after `pip install -r requirements.txt`."""
from __future__ import annotations

import importlib.util
import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path

from app.broker import (DEVICE_USER, PUBLISHER_USER, EmbeddedBroker,
                        build_broker_config, load_or_create_credentials,
                        write_hashed_password_file)

HAVE_MQTT = importlib.util.find_spec("amqtt") is not None and importlib.util.find_spec("paho") is not None


@unittest.skipUnless(HAVE_MQTT, "Install Python dependencies to run the MQTT network integration test")
class TestMQTTEndToEnd(unittest.TestCase):
    def test_local_broker_auth_qos1_retained_and_write_acl(self):
        import paho.mqtt.client as mqtt

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            credentials = load_or_create_credentials(root / "credentials.json")
            password_file = root / "hashed.txt"
            write_hashed_password_file(password_file, credentials)
            topic = "private/btc/1m/latest"
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                port = probe.getsockname()[1]
            broker = EmbeddedBroker(build_broker_config("127.0.0.1", port, topic, password_file))
            broker.start()
            clients = []
            try:
                reader_received = []
                ready = threading.Event()
                delivery = threading.Event()
                reader = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv311)
                reader.username_pw_set(DEVICE_USER, credentials.device_password)
                def on_connect(client, userdata, flags, reason_code, properties):
                    if reason_code == 0:
                        client.subscribe(topic, qos=1)
                def on_subscribe(client, userdata, mid, reason_codes, properties):
                    ready.set()
                def on_message(client, userdata, msg):
                    reader_received.append(msg.payload)
                    delivery.set()
                reader.on_connect = on_connect
                reader.on_subscribe = on_subscribe
                reader.on_message = on_message
                reader.connect("127.0.0.1", port)
                reader.loop_start()
                clients.append(reader)
                self.assertTrue(ready.wait(5), "reader failed to authenticate")

                writer_ready = threading.Event()
                writer = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv311)
                writer.on_connect = lambda c, u, f, rc, p: writer_ready.set() if rc == 0 else None
                writer.username_pw_set(PUBLISHER_USER, credentials.publisher_password)
                writer.connect("127.0.0.1", port)
                writer.loop_start()
                clients.append(writer)
                self.assertTrue(writer_ready.wait(5), "publisher failed to authenticate")
                result = writer.publish(topic, payload=b"test-data", qos=1, retain=True)
                result.wait_for_publish(timeout=5)
                self.assertTrue(delivery.wait(5), "reader did not receive published data")
                self.assertEqual(reader_received, [b"test-data"])

                # An authenticated read-only device cannot inject fake prices.
                reader.publish(topic, payload=b"fake-data", qos=1)
                time.sleep(0.5)
                self.assertNotIn(b"fake-data", reader_received)

                # The connection without any login must be refused.
                denied = threading.Event()
                anon = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, protocol=mqtt.MQTTv311)
                def anon_connect(client, userdata, flags, reason_code, properties):
                    if reason_code != 0:
                        denied.set()
                anon.on_connect = anon_connect
                anon.connect("127.0.0.1", port)
                anon.loop_start()
                clients.append(anon)
                self.assertTrue(denied.wait(5), "anonymous MQTT connection was accepted")
            finally:
                for client in clients:
                    client.disconnect()
                    client.loop_stop()
                broker.close()
