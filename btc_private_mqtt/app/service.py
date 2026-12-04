"""Private BTC minute market feed: Kraken OHLC -> SQLite -> embedded MQTT."""
from __future__ import annotations

import json
import logging
import os
import signal
import sqlite3
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

from .broker import (
    PUBLISHER_USER, EmbeddedBroker, build_broker_config,
    load_or_create_credentials, write_hashed_password_file,
)

LOG = logging.getLogger("btc-mqtt")
API_URL = "https://api.kraken.com/0/public/OHLC"
STOP = threading.Event()


@dataclass(frozen=True)
class Candle:
    ts: int
    open: float
    high: float
    low: float
    close: float
    volume: float


def iso(ts: int) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def parse_kraken_ohlc(payload: dict, now: float | None = None) -> list[Candle]:
    """Parse completed 1m OHLC only. Latest API row is usually unfinished."""
    if payload.get("error"):
        raise ValueError(f"Kraken returned errors: {payload['error']}")
    result = payload.get("result")
    if not isinstance(result, dict):
        raise ValueError("Kraken result missing")
    keys = [key for key in result if key != "last"]
    if len(keys) != 1:
        raise ValueError(f"Expected one OHLC series, got: {keys}")
    rows = result[keys[0]]
    this_minute = int((now if now is not None else time.time()) // 60) * 60
    candles: dict[int, Candle] = {}
    for row in rows:
        ts = int(row[0])
        if ts % 60 != 0 or ts + 60 > this_minute:
            continue
        candle = Candle(ts, float(row[1]), float(row[2]), float(row[3]),
                        float(row[4]), float(row[6]))
        if candle.close <= 0 or candle.high < candle.low:
            continue
        candles[ts] = candle
    return [candles[t] for t in sorted(candles)]


def predict_next(candles: list[Candle]) -> tuple[float, float]:
    """SMA(5) and 3-minute momentum extrapolation based on CLOSED candles.

    Requires exactly consecutive last 5 candles (no missing minute).
    """
    if len(candles) < 5:
        raise ValueError("At least 5 completed candles are required")
    five = candles[-5:]
    if any(five[i + 1].ts - five[i].ts != 60 for i in range(4)):
        raise ValueError("The last five minutes are not contiguous")
    prices = [c.close for c in five]
    sma5 = sum(prices) / 5
    momentum3 = prices[-1] + (prices[-1] - prices[-4]) / 3
    return round(sma5, 2), round(momentum3, 2)


def init_db(path: str) -> sqlite3.Connection:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=15)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA busy_timeout=15000")
    db.execute("""CREATE TABLE IF NOT EXISTS btc_ohlc_1m (
      candle_ts INTEGER PRIMARY KEY,
      open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
      close REAL NOT NULL, volume REAL NOT NULL,
      source TEXT NOT NULL DEFAULT 'kraken',
      inserted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS btc_predictions_1m (
      source_candle_ts INTEGER PRIMARY KEY,
      predicted_candle_ts INTEGER NOT NULL,
      price REAL NOT NULL, sma5 REAL NOT NULL, momentum3 REAL NOT NULL,
      inserted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
      FOREIGN KEY(source_candle_ts) REFERENCES btc_ohlc_1m(candle_ts)
    )""")
    db.commit()
    return db


def save_candles(db: sqlite3.Connection, candles: list[Candle]) -> None:
    with db:
        db.executemany("""INSERT OR IGNORE INTO btc_ohlc_1m
            (candle_ts, open, high, low, close, volume) VALUES (?, ?, ?, ?, ?, ?)""",
            [(c.ts, c.open, c.high, c.low, c.close, c.volume) for c in candles])


def make_payload(db: sqlite3.Connection, now: float | None = None) -> dict | None:
    latest = db.execute("""SELECT candle_ts, open, high, low, close, volume
                           FROM btc_ohlc_1m ORDER BY candle_ts DESC LIMIT 5""").fetchall()
    if len(latest) < 5:
        return None
    candles = [Candle(*row) for row in reversed(latest)]
    # Never publish a stale forecast (e.g. when API access has failed).
    current_minute = int((now if now is not None else time.time()) // 60) * 60
    if candles[-1].ts != current_minute - 60:
        return None
    sma5, momentum3 = predict_next(candles)
    last = candles[-1]
    with db:
        db.execute("""INSERT OR IGNORE INTO btc_predictions_1m
           (source_candle_ts, predicted_candle_ts, price, sma5, momentum3)
           VALUES (?, ?, ?, ?, ?)""",
           (last.ts, last.ts + 60, last.close, sma5, momentum3))
    return {
        "price": round(last.close, 2),
        "prediction_sma5": sma5,
        "prediction_momentum3": momentum3,
        "currency": "USD",
        "market": "BTC/USD",
        "source": "kraken",
        "interval_seconds": 60,
        "candle_time": iso(last.ts),
        "prediction_for": iso(last.ts + 60),
    }


def fetch_ohlc(session: requests.Session, pair: str, timeout: int) -> list[Candle]:
    r = session.get(API_URL, params={"pair": pair, "interval": 1}, timeout=timeout)
    r.raise_for_status()
    return parse_kraken_ohlc(r.json())


class Publisher:
    def __init__(self, host: str, port: int, username: str, password: str, topic: str):
        import paho.mqtt.client as mqtt

        self._mqtt = mqtt
        self.topic = topic
        self.connected = threading.Event()
        self.generation = 0
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                                  client_id="btc_price_publisher", clean_session=True)
        self.client.username_pw_set(username, password)
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.reconnect_delay_set(min_delay=1, max_delay=60)
        self.host = host
        self.port = port

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code == 0:
            self.generation += 1
            self.connected.set()
            LOG.info("Connected to local authenticated MQTT broker")
        else:
            self.connected.clear()
            LOG.error("MQTT authentication/connection failed: %s", reason_code)

    def _on_disconnect(self, client, userdata, disconnect_flags, reason_code, properties):
        self.connected.clear()
        LOG.warning("MQTT disconnected: %s", reason_code)

    def start(self):
        self.client.connect_async(self.host, self.port, keepalive=60)
        self.client.loop_start()

    def publish(self, payload: dict) -> bool:
        if not self.connected.is_set():
            return False
        encoded = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
        info = self.client.publish(self.topic, encoded, qos=1, retain=True)
        if info.rc != self._mqtt.MQTT_ERR_SUCCESS:
            LOG.warning("MQTT publish queueing failed: %s", info.rc)
            return False
        try:
            info.wait_for_publish(timeout=8)
        except (RuntimeError, ValueError) as exc:
            LOG.warning("MQTT publish acknowledgment failed: %s", exc)
            return False
        if not info.is_published():
            LOG.warning("MQTT publish acknowledgment timed out")
            return False
        return True

    def close(self):
        self.client.disconnect()
        self.client.loop_stop()


def run() -> None:
    load_dotenv()
    logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    # No CA or Mosquitto setup: the broker starts in this Python process.
    # Credentials are generated once and reused after restarts.
    db_path = Path(os.getenv("DATABASE_PATH", "./data/btc.sqlite3"))
    cred_path = Path(os.getenv("CREDENTIALS_PATH", str(db_path.parent / "mqtt_credentials.json")))
    auth_path = cred_path.with_name("mqtt_auth_hashes.txt")
    bind = os.getenv("MQTT_BIND", "127.0.0.1")
    port = int(os.getenv("MQTT_PORT", "1883"))
    topic = os.getenv("MQTT_TOPIC", "private/btc/1m/latest")
    creds = load_or_create_credentials(cred_path)
    write_hashed_password_file(auth_path, creds)
    broker = EmbeddedBroker(build_broker_config(bind, port, topic, auth_path))
    if bind != "127.0.0.1":
        LOG.warning("MQTT 无 TLS，监听 %s:%s；仅限可信局域网或 VPN，切勿直接暴露公网", bind, port)
    db = init_db(str(db_path))
    broker.start()
    LOG.info("MQTT broker listening on %s:%d, topic=%s", bind, port, topic)
    LOG.info("订阅账号=%s；设备密码查看 %s（文件权限 0600）", "esp32_001", cred_path)
    publisher_host = "127.0.0.1" if bind == "0.0.0.0" else bind
    publisher = Publisher(publisher_host, port, PUBLISHER_USER,
                          creds.publisher_password, topic)
    publisher.start()
    session = requests.Session()
    last_published: tuple[int, int] | None = None
    latest_payload: dict | None = None
    pair = os.getenv("KRAKEN_PAIR", "XBTUSD")
    timeout = int(os.getenv("KRAKEN_TIMEOUT_SECONDS", "12"))
    next_fetch = 0.0
    try:
        while not STOP.is_set():
            now = time.time()
            if now >= next_fetch:
                try:
                    candles = fetch_ohlc(session, pair, timeout)
                    if candles:
                        save_candles(db, candles)
                        latest_payload = make_payload(db)
                        if latest_payload:
                            LOG.info("Latest closed=%s price=%.2f SMA5=%.2f MOM3=%.2f",
                                     latest_payload["candle_time"], latest_payload["price"],
                                     latest_payload["prediction_sma5"],
                                     latest_payload["prediction_momentum3"])
                        else:
                            LOG.warning("No contiguous five-candle fresh window yet")
                    else:
                        LOG.warning("No completed candles returned")
                    # Fetch a few seconds after the start of next minute.
                    next_fetch = (int(time.time() // 60) + 1) * 60 + 5
                except (requests.RequestException, ValueError, KeyError, TypeError,
                        sqlite3.Error) as exc:
                    LOG.exception("Fetch/store failed: %s", exc)
                    latest_payload = None
                    next_fetch = time.time() + 10

            if latest_payload and publisher.connected.is_set():
                ts = latest_payload["candle_time"]
                signature = (ts, publisher.generation)
                # Avoid publishing old retained data after a new minute begins.
                candle_end = datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp() + 60
                fresh = int(time.time() // 60) * 60 == int(candle_end)
                if fresh and last_published != signature and publisher.publish(latest_payload):
                    last_published = signature
                    LOG.info("Published %s (QoS 1, retained)", ts)
            STOP.wait(1)
    finally:
        session.close()
        publisher.close()
        db.close()
        broker.close()


def _stop(signum, frame):
    STOP.set()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    run()
