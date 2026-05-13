# WebSocket 实时通知服务

一个纯 Go 标准库实现的 WebSocket 实时通知服务，不依赖任何第三方包。

## 功能特性

- ✅ 纯 Go 标准库实现 WebSocket 协议
- ✅ 支持多客户端同时连接
- ✅ 订阅/发布模式
- ✅ 通知按级别（info/warn/error）颜色区分
- ✅ 按 topic 过滤通知
- ✅ 心跳检测（30秒ping，60秒超时断开）

## 快速开始

### 启动服务

```bash
go run main.go
```

服务启动后监听在 `:8080` 端口。

### 访问前端页面

打开浏览器访问：`http://localhost:8080`

### 订阅话题

在前端页面输入话题名称（如：`system`、`news`），点击"订阅话题"按钮。

## 发送通知

使用 POST 请求向 `/notify` 接口发送通知，通知会推送给所有订阅了对应 topic 的客户端。

### 使用 curl 发送通知

```bash
# 发送 info 级别通知
curl -X POST http://localhost:8080/notify \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "system",
    "message": "服务器启动成功",
    "level": "info"
  }'

# 发送 warn 级别通知
curl -X POST http://localhost:8080/notify \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "system",
    "message": "CPU 使用率超过 80%",
    "level": "warn"
  }'

# 发送 error 级别通知
curl -X POST http://localhost:8080/notify \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "system",
    "message": "数据库连接失败",
    "level": "error"
  }'
```

### 接口说明

**POST /notify**

请求体（JSON）：

| 字段    | 类型   | 说明                       |
|---------|--------|----------------------------|
| topic   | string | 通知话题名称               |
| message | string | 通知内容                   |
| level   | string | 通知级别：info/warn/error  |

响应：

```json
{
  "status": "ok"
}
```

## 项目结构

```
.
├── main.go      # 后端服务（WebSocket 实现）
├── index.html   # 前端页面
└── README.md    # 说明文档
```

## 技术实现

### WebSocket 协议实现

1. **握手过程**：处理 HTTP Upgrade 请求，计算 Sec-WebSocket-Accept
2. **帧解析**：解析 WebSocket 数据帧，支持掩码解码
3. **帧封装**：封装 WebSocket 数据帧，支持不同长度的 payload

### 心跳机制

- 服务端每 30 秒发送 ping 帧
- 客户端自动响应 pong 帧
- 服务端 60 秒未收到 pong 则断开连接

### 并发安全

使用 `sync.RWMutex` 保护客户端和话题的映射，确保并发安全。
