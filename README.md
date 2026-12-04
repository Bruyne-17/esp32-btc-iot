# ESP32-S3 环境监测与 BTC 分钟行情终端

## 工程目录
- btc_private_mqtt/ 为阿里云 CentOS 服务，含 Kraken 采集、SQLite、预测、内嵌 MQTT Broker、systemd 单元与测试。
- device/ 为 ESP32-S3 MicroPython 程序，含 OLED 驱动、MQTT 和校时库。原 esp32_btc_pj 与 copy 为上板副本。
- dashboard/ 为 Flask 仪表盘。部署细节见各子目录说明。

## 复现
1. 在 CentOS 进入 btc_private_mqtt，使用 Python 3.10 或更高版本创建虚拟环境，执行 pip install -r requirements.txt，再执行 python -m app.service。另开终端，在同一环境运行 python -m app.subscribe 验证本机订阅。首次启动会生成 data/mqtt_credentials.json。
2. 默认 Broker 仅监听 127.0.0.1:1883。跨主机接入时配置 MQTT_BIND 和防火墙。这个版本使用明文 MQTT，建议通过 VPN 接入。将订阅端 BTC_MQTT_HOST 设为可达的 Broker 地址。
3. 将 device/config.example.py 复制为 device/config.py，填写 Wi-Fi、独立客户端 ID、主题和只读设备账号密码。安装 ESP32-S3 MicroPython 固件；将 main.py、config.py、btc_feed.py、ssd1306.py 和 lib/ 上传至开发板根目录后复位。OLED SCL/SDA 接 GPIO4/5，DHT11 数据线接 GPIO6。
4. 在 dashboard 安装 requirements.txt，复制 .env.example 为 .env，填写设备只读账号密码、服务器地址及与设备相同的温湿度主题，运行 python app.py，打开 http://127.0.0.1:5000。
5. 服务端回归测试：在 btc_private_mqtt 目录执行 python -m unittest discover -s tests -v。

## 版本与配置
提交包包含项目源码和仅保留源码文件的 Git 历史，真实凭据、数据库、运行缓存及历史部署副本均未纳入源码归档。设备订阅主题 private/btc/1m/latest。2026-11-23 曾完成电脑端公网订阅验证；ESP32 实物联调需结合现场串口和 OLED 确认。

## GitHub 仓库与课程材料

公开仓库：[Bruyne-17/esp32-btc-iot](https://github.com/Bruyne-17/esp32-btc-iot)。课程源码提交版为 course-v1.3。请下载 [含 .git 的源码包](https://github.com/Bruyne-17/esp32-btc-iot/releases/download/course-v1.3/course-source-with-git.zip)。解压后可执行 git log 查看历史。包内过滤了报告和幻灯片，因此部分提交编号与远端不同。
