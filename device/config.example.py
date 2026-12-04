"""Copy to config.py, then fill in Wi-Fi credentials and unique MQTT topics."""

WIFI_NAME = ""
WIFI_PASSWORD = ""

MQTT_BROKER = "broker.emqx.io"
MQTT_PORT = 1883
MQTT_CLIENT_ID = "esp32s3-sensor-0000"
MQTT_USER = ""
MQTT_PASSWORD = ""
MQTT_TOPIC_PUB = "sc104/0000/get_temperature"
MQTT_TOPIC_SUB = "sc104/0000/set_temperature"

I2C_SCL_PIN = 4
I2C_SDA_PIN = 5
DHT_PIN = 6

SENSOR_INTERVAL_MS = 10000
WIFI_RETRY_MS = 5000
MQTT_RETRY_MS = 5000

BTC_MQTT_HOST = "47.103.121.105"
BTC_MQTT_PORT = 1883
BTC_MQTT_CLIENT_ID = "esp32s3-btc-0000"
BTC_MQTT_USER = "esp32_001"
BTC_MQTT_PASSWORD = ""
BTC_MQTT_TOPIC = "private/btc/1m/latest"
BTC_MAX_AGE_SECONDS = 180
