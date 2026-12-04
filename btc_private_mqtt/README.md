# BTC 私有 MQTT 分钟行情服务（CentOS / 纯 Python 版）

Kraken 公共 BTC/USD 1 分钟 OHLC（**只使用已收盘 K 线**）→ SQLite → SMA(5) / 三分钟动量预测 → **内嵌 Python MQTT Broker** → QoS 1 + retain 发布到 `private/btc/1m/latest`。

**与旧版的区别**：已经移除自签 CA、证书签发脚本、Mosquitto、mosquitto_passwd、systemd override、独立 TLS 8883 端口等流程。现在只需 Python 3.10+ 及 `requirements.txt` 中的依赖。aMQTT 内嵌启动 broker，自动生成强随机密码和访问控制，完全不依赖证书。`amqtt` 提供 MQTT 3.1.1 协议支持（ESP32 / Paho / mosquitto_sub 等客户端均可用）。

> ⚠️ **安全说明**：取消 CA/TLS 不等于取消账号认证。本版仍使用用户名/密码 + 主题 ACL。普通 MQTT TCP **没有加密**，用户名、密码和行情均可能被网络旁路监听；默认只监听 `127.0.0.1:1883`，不会暴露给公网。远程设备请使用受信任局域网或 VPN + 防火墙，**不要把 1883 直接开放给互联网**。

## 1. CentOS 上快速启动

要求：**Python 3.10 及以上**，网络能访问 Kraken API。CentOS 7 自带 Python 版本通常较旧，应先安装 Python 3.10+；不要替换系统默认的 `python` 命令。

```bash
# 把整个项目复制到服务器，进入项目根目录（包含 requirements.txt）
cd btc_private_mqtt

python3.11 -m venv .venv         # 也可以用 python3.10、python3.12 等
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m app.service
```

不需要执行任何 CA 脚本、不需要单独安装 Mosquitto、不需要先写 `.env`，就能启动。首次运行自动创建：

- `data/btc.sqlite3`：行情和预测结果；
- `data/mqtt_credentials.json`：发布端和设备端的随机账号密码（权限 **0600**）；
- `data/mqtt_auth_hashes.txt`：供 broker 验证密码的 Argon2 哈希（权限 **0600**）。

如果本机有另一个 broker 占用端口 1883，请修改 `.env` 中 `MQTT_PORT`，不要同时运行原 Mosquitto。

首次启动可用以下命令查看设备账号密码：

```bash
cat data/mqtt_credentials.json
```

默认设备用户名是 `esp32_001`，密码是 JSON 中的 `device_password`。发布端账号 `btc_publisher` 自动由 Python 程序使用，不需要手工填写。**备份并保护好 credentials.json**；不要提交到 Git、不要分享发布端密码。要轮换密码：先关闭服务，备份并删除此文件，再重新启动；原设备需要更新密码。

## 2. 同服务器上订阅测试

另开一个 shell，保持服务端在运行：

```bash
.venv/bin/python -m app.subscribe
```

这个订阅测试程序从 `data/mqtt_credentials.json` 自动读取设备密码，连接本机 `127.0.0.1:1883`。行情每分钟更新一次，启动后首次消息可能需等待 Kraken 返回已收盘数据。也可使用任何 MQTT 3.1.1 客户端：

```bash
mosquitto_sub -h 127.0.0.1 -p 1883 \
  -u esp32_001 -P 'JSON文件中的device_password' \
  -t 'private/btc/1m/latest' -q 1 -v
```

**注意：** `mosquitto_sub` 仅是可选测试工具，不是服务端运行依赖。订阅端要检查消息里的 `candle_time`（retained 消息可能过期）。

## 3. 让局域网 / VPN 中的 ESP32 连接

复制并编辑可选配置：

```bash
cp .env.example .env
# 把 MQTT_BIND 改为 0.0.0.0，然后重启 python 服务
```

```dotenv
MQTT_BIND=0.0.0.0
MQTT_PORT=1883
```

ESP32 连接参数：

| 参数 | 值 |
|---|---|
| 协议 | MQTT 3.1.1，明文 TCP（**没有 CA / TLS**） |
| 主机 | CentOS 服务器的局域网或 VPN IP |
| 端口 | `1883` |
| 用户名 | `esp32_001` |
| 密码 | `data/mqtt_credentials.json` 的 `device_password` |
| 订阅 Topic | `private/btc/1m/latest` |
| QoS | `1` |

**CentOS 防火墙只允许可信设备的源 IP 访问 1883**，并限制云安全组。请避免执行 `firewall-cmd --add-port=1883/tcp` 将端口公开给所有来源；若设备经公网连接，应使用 VPN 或恢复带证书验证的 TLS 方案。

ACL 规则：`btc_publisher` 仅可发布该主题，`esp32_001` 仅可订阅该主题；禁止匿名登录和其它主题。

## 4. 环境变量（全部可选）

| 变量 | 默认 | 作用 |
|---|---|---|
| `DATABASE_PATH` | `./data/btc.sqlite3` | SQLite 文件路径 |
| `CREDENTIALS_PATH` | 与 SQLite 同目录的 `mqtt_credentials.json` | 自动生成或读取 MQTT 密码 |
| `MQTT_BIND` | `127.0.0.1` | Broker 监听地址（远程需要手动改为 `0.0.0.0`） |
| `MQTT_PORT` | `1883` | MQTT TCP 端口 |
| `MQTT_TOPIC` | `private/btc/1m/latest` | 发布/订阅主题 |
| `KRAKEN_PAIR` | `XBTUSD` | Kraken 交易对 |
| `KRAKEN_TIMEOUT_SECONDS` | `12` | 请求超时秒数 |
| `LOG_LEVEL` | `INFO` | 日志级别 |

程序会从项目当前目录的 `.env` 自动读取这些变量，也能用系统环境变量设置。不再需要 `MQTT_PASSWORD`、`MQTT_USER`、`MQTT_HOST`、`ca.crt`、`server.key`、`server.crt`。

## 5. CentOS 配置为 systemd 服务（可选）

下面使用 `/opt/btc-private-mqtt`，先把代码放入该目录并在此安装 `.venv`。创建专用系统用户并授权项目目录写入 `data/`：

```bash
sudo useradd --system --home-dir /opt/btc-private-mqtt --shell /sbin/nologin btcfeed
sudo chown -R btcfeed:btcfeed /opt/btc-private-mqtt
sudo chmod 750 /opt/btc-private-mqtt
sudo install -m 644 deploy/btc-mqtt.service /etc/systemd/system/btc-mqtt.service
sudo systemctl daemon-reload
sudo systemctl enable --now btc-mqtt
sudo journalctl -u btc-mqtt -f
```

若用户已存在，`useradd` 这一步跳过。systemd 运行时文件位置为 `/opt/btc-private-mqtt/data/`；如需外部 ESP32 访问，请由该用户可读的 `.env` 配置 `MQTT_BIND=0.0.0.0`，并配置防火墙。可执行：

```bash
sudo -u btcfeed cat /opt/btc-private-mqtt/data/mqtt_credentials.json
```

## 6. 载荷示例和局限

```json
{"price":95000.0,"prediction_sma5":94980.5,"prediction_momentum3":95025.2,"currency":"USD","market":"BTC/USD","source":"kraken","interval_seconds":60,"candle_time":"2026-11-23T10:28:00Z","prediction_for":"2026-11-23T10:29:00Z"}
```

- 只处理已经收盘的 1 分钟 K 线。预测分别是最近五分钟收盘价均值和基于三分钟变动的线性外推，属于技术示范，不是投资建议。
- 数据未连续或 API 延迟时停止发布新预测，避免发送伪装成新数据的旧值；Kraken OHLC API 的历史补录范围有限。
- Broker 使用 QoS1 retain；本版的 broker 消息保留在**进程内存**中，重启后要等下一次成功发布才会重新生成 retained 消息，不同于原 Mosquitto 的磁盘持久化。
- 原始行情和历史预测仍持久保存于 SQLite。
- 没有公开 HTTP API，也不包含任何交易操作。

## 7. 自测

```bash
.venv/bin/python -m unittest discover -s tests -v
```

自测包括原有行情计算测试、密码文件和 broker ACL 配置测试。上线前建议再用 ESP32 实机验证协议、权限和断线重连。
