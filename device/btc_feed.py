"""Validate retained minute-candle messages from the private MQTT broker."""

import time
import ujson


def _seconds(year, month, day, hour, minute, second):
    if not (1 <= month <= 12 and 0 <= hour < 24 and 0 <= minute < 60 and 0 <= second < 60):
        raise ValueError("invalid UTC timestamp")
    leap = year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)
    lengths = (31, 29 if leap else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)
    if not 1 <= day <= lengths[month - 1]:
        raise ValueError("invalid UTC date")
    previous = year - 1
    days = previous * 365 + previous // 4 - previous // 100 + previous // 400
    days += sum(lengths[:month - 1]) + day - 1
    return days * 86400 + hour * 3600 + minute * 60 + second


def _parse_utc(value):
    if not isinstance(value, str) or len(value) != 20 or value[4] != "-" or value[7] != "-" or value[10] != "T" or value[13] != ":" or value[16] != ":" or value[19] != "Z":
        raise ValueError("expected YYYY-MM-DDTHH:MM:SSZ")
    return _seconds(int(value[:4]), int(value[5:7]), int(value[8:10]),
                    int(value[11:13]), int(value[14:16]), int(value[17:19]))


def _now_seconds():
    utc = time.gmtime()
    if utc[0] < 2024:
        raise ValueError("clock is not synchronized")
    return _seconds(utc[0], utc[1], utc[2], utc[3], utc[4], utc[5])


def parse_message(message, max_age_seconds=180, now_seconds=None):
    data = ujson.loads(message.decode() if isinstance(message, bytes) else message)
    if not isinstance(data, dict) or data.get("currency") != "USD":
        raise ValueError("expected BTC/USD JSON object")
    if data.get("market", "BTC/USD") != "BTC/USD":
        raise ValueError("wrong market")
    candle = _parse_utc(data["candle_time"])
    predicted = _parse_utc(data["prediction_for"])
    if predicted != candle + 60:
        raise ValueError("prediction timestamp does not follow candle")
    now = _now_seconds() if now_seconds is None else now_seconds
    age = now - (candle + 60)
    if age < 0 or age > max_age_seconds:
        raise ValueError("retained market message is stale or from the future")
    values = []
    for key in ("price", "prediction_sma5", "prediction_momentum3"):
        number = float(data[key])
        if number != number or number <= 0 or number > 1000000000:
            raise ValueError("invalid " + key)
        values.append(number)
    return {
        "price": values[0],
        "prediction_sma5": values[1],
        "prediction_momentum3": values[2],
        "candle_time": data["candle_time"],
        "prediction_for": data["prediction_for"],
        "candle_end_seconds": candle + 60,
    }


def is_fresh(market_data, max_age_seconds=180, now_seconds=None):
    if market_data is None:
        return False
    try:
        now = _now_seconds() if now_seconds is None else now_seconds
        age = now - market_data["candle_end_seconds"]
        return 0 <= age <= max_age_seconds
    except (ValueError, KeyError):
        return False
