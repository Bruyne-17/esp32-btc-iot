"""ESP32-S3: DHT11/OLED + public sensor MQTT + private BTC MQTT."""

import time
import network
import ntptime
import ujson
from machine import Pin, I2C
from dht import DHT11
from umqtt.simple import MQTTClient, MQTTException

import btc_feed
# Wi-Fi, both MQTT brokers, topics and credentials are configured in config.py.
import config
import ssd1306


target_temperature = None
market_data = None


def on_sensor_message(topic, message):
    global target_temperature
    if topic != config.MQTT_TOPIC_SUB.encode():
        return
    try:
        value = float(ujson.loads(message.decode())["target_temperature"])
        if -40 <= value <= 100:
            target_temperature = value
            print("Target temperature:", value)
    except (ValueError, TypeError, KeyError) as error:
        print("Invalid target message:", error)


def on_market_message(topic, message):
    global market_data
    if topic != config.BTC_MQTT_TOPIC.encode():
        return
    try:
        market_data = btc_feed.parse_message(message, config.BTC_MAX_AGE_SECONDS)
        print("BTC closed candle:", market_data["candle_time"], market_data["price"])
    except (ValueError, TypeError, KeyError) as error:
        print("Ignored BTC message:", error)


def connect_wifi(wlan):
    if wlan.isconnected():
        return True
    wlan.active(True)
    try:
        wlan.connect(config.WIFI_NAME, config.WIFI_PASSWORD)
    except OSError as error:
        print("WiFi connect error:", error)
        return False
    started = time.ticks_ms()
    while not wlan.isconnected() and time.ticks_diff(time.ticks_ms(), started) < 10000:
        time.sleep_ms(200)
    if wlan.isconnected():
        print("WiFi connected:", wlan.ifconfig()[0])
        try:
            ntptime.settime()  # TLS validation and stale-candle checks need UTC time.
            print("Clock synchronized")
        except Exception as error:
            print("NTP failed; private MQTT may be unavailable:", error)
        return True
    print("WiFi unavailable")
    return False


def connect_sensor_mqtt():
    client = MQTTClient(config.MQTT_CLIENT_ID, config.MQTT_BROKER,
                        port=config.MQTT_PORT, user=config.MQTT_USER,
                        password=config.MQTT_PASSWORD, keepalive=60)
    client.set_callback(on_sensor_message)
    client.connect()
    client.subscribe(config.MQTT_TOPIC_SUB)
    print("Sensor MQTT subscribed:", config.MQTT_TOPIC_SUB)
    return client


def connect_private_mqtt():
    client = MQTTClient(
        config.BTC_MQTT_CLIENT_ID, config.BTC_MQTT_HOST,
        port=config.BTC_MQTT_PORT,
        user=config.BTC_MQTT_USER,
        password=config.BTC_MQTT_PASSWORD,
        keepalive=60,
    )
    client.set_callback(on_market_message)
    client.connect()
    client.subscribe(config.BTC_MQTT_TOPIC, qos=1)
    print("Private BTC MQTT subscribed:", config.BTC_MQTT_TOPIC)
    return client


def draw(oled, temperature, humidity, sensor_ok, private_ok):
    if oled is None:
        return
    fresh = btc_feed.is_fresh(market_data, config.BTC_MAX_AGE_SECONDS)
    oled.fill(0)
    oled.text("T:{}C H:{}%".format(
        temperature if temperature is not None else "--",
        humidity if humidity is not None else "--"), 0, 0)
    target = "--" if target_temperature is None else "{:.1f}".format(target_temperature)
    oled.text("Set:{}C".format(target), 0, 9)
    oled.text("BTC/USD 1m close", 0, 18)
    if fresh:
        oled.text("${:.0f}".format(market_data["price"]), 0, 27)
        oled.text("SMA5 ${:.0f}".format(market_data["prediction_sma5"]), 0, 36)
        oled.text("MOM3 ${:.0f}".format(market_data["prediction_momentum3"]), 0, 45)
    else:
        oled.text("No fresh candle", 0, 27)
    oled.text("S:{} B:{}".format("OK" if sensor_ok else "--",
                                 "OK" if private_ok else "--"), 0, 54)
    oled.show()


def main():
    if not config.WIFI_NAME or not config.MQTT_CLIENT_ID:
        raise ValueError("Set WIFI_NAME and MQTT_CLIENT_ID in config.py")
    private_enabled = bool(config.BTC_MQTT_USER and config.BTC_MQTT_PASSWORD)
    if not private_enabled:
        print("Private BTC credentials not configured; sensor functions remain available")

    i2c = I2C(0, scl=Pin(config.I2C_SCL_PIN), sda=Pin(config.I2C_SDA_PIN))
    addresses = i2c.scan()
    oled = ssd1306.SSD1306_I2C(128, 64, i2c, addr=addresses[0]) if addresses else None
    if oled is None:
        print("OLED not found; continuing without display")
    sensor = DHT11(Pin(config.DHT_PIN))
    wlan = network.WLAN(network.STA_IF)
    sensor_client = private_client = None
    temperature = humidity = None
    last_sensor = last_wifi = last_sensor_mqtt = last_private_mqtt = last_ping = None

    while True:
        now = time.ticks_ms()
        if not wlan.isconnected() and (last_wifi is None or time.ticks_diff(now, last_wifi) >= config.WIFI_RETRY_MS):
            last_wifi = now
            for client in (sensor_client, private_client):
                if client:
                    try:
                        client.disconnect()
                    except OSError:
                        pass
            sensor_client = private_client = None
            connect_wifi(wlan)

        if wlan.isconnected() and sensor_client is None and (last_sensor_mqtt is None or time.ticks_diff(now, last_sensor_mqtt) >= config.MQTT_RETRY_MS):
            last_sensor_mqtt = now
            try:
                sensor_client = connect_sensor_mqtt()
            except (OSError, ValueError, MQTTException) as error:
                print("Sensor MQTT connect failed:", error)

        if private_enabled and wlan.isconnected() and private_client is None and (last_private_mqtt is None or time.ticks_diff(now, last_private_mqtt) >= config.MQTT_RETRY_MS):
            last_private_mqtt = now
            try:
                private_client = connect_private_mqtt()
            except (OSError, ValueError, MQTTException) as error:
                print("Private BTC MQTT connect failed:", error)

        if sensor_client:
            try:
                sensor_client.check_msg()
            except OSError as error:
                print("Sensor MQTT lost:", error)
                sensor_client = None
        if private_client:
            try:
                private_client.check_msg()
            except OSError as error:
                print("Private BTC MQTT lost:", error)
                private_client = None

        if private_client and (last_ping is None or time.ticks_diff(now, last_ping) >= 25000):
            last_ping = now
            try:
                private_client.ping()
            except OSError as error:
                print("Private BTC MQTT ping failed:", error)
                private_client = None

        if last_sensor is None or time.ticks_diff(now, last_sensor) >= config.SENSOR_INTERVAL_MS:
            last_sensor = now
            try:
                sensor.measure()
                temperature = sensor.temperature()
                humidity = sensor.humidity()
            except OSError as error:
                print("DHT11 failed:", error)
                temperature = humidity = None
            payload = {"temperature": temperature, "humidity": humidity}
            if sensor_client:
                try:
                    sensor_client.publish(config.MQTT_TOPIC_PUB, ujson.dumps(payload).encode())
                    print("Sensor published:", payload)
                except OSError as error:
                    print("Sensor MQTT publish failed:", error)
                    sensor_client = None
            draw(oled, temperature, humidity, sensor_client is not None,
                 private_client is not None)

        time.sleep_ms(100)


main()
