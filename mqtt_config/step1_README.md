# MQTT Broker Configuration

这个目录包含本地 Mosquitto MQTT broker 的配置文件和管理脚本。

## 📁 文件结构

```
mqtt_config/
├── mosquitto.conf      # Mosquitto 配置文件
├── start_broker.sh     # 启动 broker 脚本
├── stop_broker.sh      # 停止 broker 脚本
├── status_broker.sh    # 查看 broker 状态脚本
├── mosquitto.log       # 日志文件（运行后生成）
├── mosquitto.pid       # PID 文件（运行时生成）
├── persistence/        # 消息持久化目录
└── README.md           # 本文档
```

## 🚀 快速开始

### 1. 确认 Mosquitto 已安装

本项目已经使用 Homebrew 安装了 Mosquitto：

```bash
which mosquitto
# 应该输出: /usr/local/bin/mosquitto 或 /opt/homebrew/bin/mosquitto
```

如果没有安装，运行：
```bash
brew install mosquitto
```

### 2. 启动 Broker

```bash
./mqtt_config/start_broker.sh
```

输出示例：
```
===================================
Starting Mosquitto MQTT Broker
===================================
Project: COMP5339 Assignment 2
Config: /path/to/mqtt_config/mosquitto.conf
Logs: /path/to/mqtt_config/mosquitto.log

Starting broker on localhost:1883 ...
✓ Mosquitto broker started successfully (PID: 12345)

Connection details:
  Host: localhost
  Port: 1883
  Authentication: None (allow_anonymous=true)
```

### 3. 检查状态

```bash
./mqtt_config/status_broker.sh
```

### 4. 测试连接

```bash
cd /Users/zhangxiaotian/Desktop/2025S2所有文件/COMP5339所有文件/COMP5339Ass2
python src/test_mqtt_connection.py
```

### 5. 停止 Broker

```bash
./mqtt_config/stop_broker.sh
```

## 📝 配置说明

### Mosquitto 配置 (mosquitto.conf)

当前配置要点：

- **监听地址**: `127.0.0.1:1883` (仅本机访问)
- **认证**: `allow_anonymous=true` (允许匿名连接)
- **日志**: 输出到 `mosquitto.log` 和 stdout
- **持久化**: 启用，数据保存在 `persistence/` 目录
- **最大 QoS**: 2

### MQTT 客户端配置

Python 代码中的连接配置：

```python
MQTT_CONFIG = {
    "host": "localhost",        # 本地 broker
    "port": 1883,               # 标准 MQTT 端口
    "username": None,           # 无需认证
    "password": None,           # 无需认证
    "client_id": "nem-publisher",
    "topic_template": "nem/facility/{network_region}/{facility_code}",
}
```

## 🔧 使用场景

### 场景 1: 发布 NEM 数据

```bash
# 1. 启动 broker
./mqtt_config/start_broker.sh

# 2. 发布数据 (发布前 200 条消息)
python src/mqtt_publisher.py --max-messages 200

# 3. 发布所有数据
python src/mqtt_publisher.py
```

### 场景 2: 监听特定主题

在另一个终端窗口：

```bash
# 订阅所有 NSW1 地区的消息
mosquitto_sub -h localhost -t "nem/facility/nsw1/#" -v

# 订阅所有消息
mosquitto_sub -h localhost -t "nem/#" -v
```

### 场景 3: 手动发布测试消息

```bash
mosquitto_pub -h localhost -t "test/topic" -m "Hello MQTT"
```

## 📊 Topic 结构

发布的消息使用以下 topic 结构：

```
nem/facility/{network_region}/{facility_code}
```

示例：
- `nem/facility/nsw1/eraring`
- `nem/facility/qld1/kogan_creek`
- `nem/facility/vic1/yallourn_w`

## 🔍 故障排除

### Broker 无法启动

1. **检查端口占用**:
   ```bash
   lsof -i :1883
   ```

2. **查看日志**:
   ```bash
   cat mqtt_config/mosquitto.log
   ```

3. **检查配置文件**:
   ```bash
   mosquitto -c mqtt_config/mosquitto.conf -v
   ```

### 连接测试失败

1. **确认 broker 正在运行**:
   ```bash
   ./mqtt_config/status_broker.sh
   ```

2. **检查防火墙**:
   ```bash
   # macOS 防火墙通常不会阻止 localhost 连接
   ```

3. **使用命令行工具测试**:
   ```bash
   # 订阅测试
   mosquitto_sub -h localhost -t "test/#" -v

   # 在另一个终端发布
   mosquitto_pub -h localhost -t "test/message" -m "test"
   ```

### Python 依赖问题

```bash
# 安装依赖
pip install -r requirements.txt

# 或单独安装
pip install paho-mqtt pandas requests
```

## 🔒 生产环境配置（可选）

如果需要在生产环境使用，建议启用认证：

### 1. 创建密码文件

```bash
mosquitto_passwd -c mqtt_config/mqtt_passwords.txt username
# 输入密码
```

### 2. 修改配置文件

编辑 `mosquitto.conf`，修改以下行：

```conf
# 禁用匿名访问
allow_anonymous false

# 指定密码文件
password_file /path/to/mqtt_config/mqtt_passwords.txt
```

### 3. 更新 Python 代码

```python
MQTT_CONFIG = {
    "host": "localhost",
    "port": 1883,
    "username": "your_username",
    "password": "your_password",
    ...
}
```

## 📚 参考资源

- [Mosquitto Documentation](https://mosquitto.org/documentation/)
- [Paho MQTT Python Client](https://pypi.org/project/paho-mqtt/)
- [MQTT Protocol Specification](https://mqtt.org/mqtt-specification/)
- [Assignment 2 Requirements](../COMP5339_2025s2_Assignment2.pdf)

## 💡 提示

- 日志实时查看: `tail -f mqtt_config/mosquitto.log`
- Broker 自动重启: 使用 `brew services start mosquitto` (但会使用系统配置，而非项目配置)
- 性能监控: 观察日志中的连接数和消息吞吐量
- 消息保留: 修改配置中的 `persistence` 设置来控制消息持久化行为
