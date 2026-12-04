# Flask 仪表盘

保留课堂温湿度 MQTT，并通过 `mqtt_client.py` 订阅 `btc_private_mqtt` 的 BTC 行情。当前服务使用 `esp32_001` 只读设备账号和 MQTT 1883；本地凭据放在被忽略的 `.env`，无 CA。部署和网络要求见根目录 [README](../README.md)。
