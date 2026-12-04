"""Sensor MQTT plus a separate authenticated BTC subscription."""

import json
import math
import os
import threading
import time
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), ".env"))

MQTT_BROKER = os.getenv("MQTT_BROKER", "broker.emqx.io")
MQTT_PORT = int(os.getenv("MQTT_PORT", "1883"))
MQTT_TOPIC = os.getenv("MQTT_TOPIC_PUB", "sc104/0000/get_temperature")
MQTT_SET_TOPIC = os.getenv("MQTT_TOPIC_SUB", "sc104/0000/set_temperature")

BTC_MQTT_HOST = os.getenv("BTC_MQTT_HOST", "47.103.121.105")
BTC_MQTT_PORT = int(os.getenv("BTC_MQTT_PORT", "1883"))
BTC_MQTT_TOPIC = os.getenv("BTC_MQTT_TOPIC", "private/btc/1m/latest")
BTC_MQTT_USER = os.getenv("BTC_MQTT_USER", "esp32_001")
BTC_MQTT_PASSWORD = os.getenv("BTC_MQTT_PASSWORD", "")
BTC_MAX_AGE_SECONDS = 180

_lock = threading.Lock()
_sensor = {"temperature": None, "humidity": None, "received_at": None}
_market = None
_sensor_client = None
_market_client = None


def parse_sensor_payload(payload):
    data = json.loads(payload)
    if not isinstance(data, dict):
        raise ValueError("sensor payload must be an object")
    result = {}
    for key in ("temperature", "humidity"):
        value = data.get(key)
        result[key] = None if value is None else float(value)
        if result[key] is not None and not math.isfinite(result[key]):
            raise ValueError(key + " must be finite")
    return result


def _utc_timestamp(value):
    if not isinstance(value, str) or len(value) != 20 or not value.endswith("Z"):
        raise ValueError("expected UTC timestamp ending in Z")
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def parse_market_payload(payload, now=None):
    data = json.loads(payload)
    if not isinstance(data, dict) or data.get("currency") != "USD":
        raise ValueError("expected USD market object")
    if data.get("market", "BTC/USD") != "BTC/USD":
        raise ValueError("wrong market")
    candle = _utc_timestamp(data["candle_time"])
    predicted = _utc_timestamp(data["prediction_for"])
    if predicted != candle + timedelta(minutes=1):
        raise ValueError("prediction_for must follow candle_time by one minute")
    candle_end = candle + timedelta(minutes=1)
    current = datetime.now(timezone.utc) if now is None else now
    age = (current - candle_end).total_seconds()
    if age < 0 or age > BTC_MAX_AGE_SECONDS:
        raise ValueError("retained BTC message is stale or from the future")
    values = {}
    for key in ("price", "prediction_sma5", "prediction_momentum3"):
        number = float(data[key])
        if not math.isfinite(number) or number <= 0:
            raise ValueError("invalid " + key)
        values[key] = number
    return {**values, "candle_time": data["candle_time"],
            "prediction_for": data["prediction_for"], "candle_end": candle_end}


def on_sensor_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        client.subscribe(MQTT_TOPIC)
        print("Sensor MQTT subscribed:", MQTT_TOPIC)
    else:
        print("Sensor MQTT rejected:", reason_code)


def on_sensor_message(client, userdata, msg):
    try:
        values = parse_sensor_payload(msg.payload.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, TypeError, KeyError) as error:
        print("Sensor message ignored:", error)
        return
    with _lock:
        _sensor.update(values)
        _sensor["received_at"] = int(time.time())


def on_market_connect(client, userdata, flags, reason_code, properties):
    if reason_code == 0:
        client.subscribe(BTC_MQTT_TOPIC, qos=1)
        print("Private BTC MQTT subscribed:", BTC_MQTT_TOPIC)
    else:
        print("Private BTC MQTT rejected:", reason_code)


def on_market_message(client, userdata, msg):
    global _market
    try:
        values = parse_market_payload(msg.payload.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, TypeError, KeyError) as error:
        print("BTC message ignored:", error)
        return
    with _lock:
        _market = values


def get_latest_data():
    with _lock:
        result = dict(_sensor)
        market = dict(_market) if _market is not None else None
    fresh = market is not None and 0 <= (datetime.now(timezone.utc) - market["candle_end"]).total_seconds() <= BTC_MAX_AGE_SECONDS
    result.update({
        "btc_usd": market["price"] if fresh else None,
        "prediction_sma5": market["prediction_sma5"] if fresh else None,
        "prediction_momentum3": market["prediction_momentum3"] if fresh else None,
        "candle_time": market["candle_time"] if fresh else None,
        "prediction_for": market["prediction_for"] if fresh else None,
        "btc_status": "fresh" if fresh else "stale_or_unavailable",
    })
    return result


def publish_set_temperature(temp):
    if _sensor_client is None or not _sensor_client.is_connected():
        return False
    info = _sensor_client.publish(
        MQTT_SET_TOPIC,
        json.dumps({"target_temperature": temp}, separators=(",", ":")),
    )
    return info.rc == mqtt.MQTT_ERR_SUCCESS


def start_mqtt():
    global _sensor_client, _market_client
    if _sensor_client is None:
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="iot_dashboard_sensor")
        client.on_connect = on_sensor_connect
        client.on_message = on_sensor_message
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        client.connect_async(MQTT_BROKER, MQTT_PORT, 60)
        client.loop_start()
        _sensor_client = client

    if _market_client is None:
        if not BTC_MQTT_PASSWORD:
            print("Private BTC MQTT disabled: set device account password")
            return
        client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="iot_dashboard_private_btc")
        client.username_pw_set(BTC_MQTT_USER, BTC_MQTT_PASSWORD)
        client.on_connect = on_market_connect
        client.on_message = on_market_message
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        client.connect_async(BTC_MQTT_HOST, BTC_MQTT_PORT, 60)
        client.loop_start()
        _market_client = client
