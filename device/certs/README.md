当前 `btc_private_mqtt` 服务使用 MQTT 1883 明文 TCP，不使用 CA 或此目录。若以后启用 TLS，需要同时调整服务端监听、客户端 TLS 配置，并使用与服务器证书匹配的可信 CA。
