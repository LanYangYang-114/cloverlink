# 命令协议

发布器向 `cloverlink/<id>/command` 发布 UTF-8 JSON 对象，使用 QoS 1、关闭 retain。使用前请阅读[安全指南](security.md)；`<id>` 和主题前缀见 [MQTT 文档](mqtt.md)。

## 请求

| 字段 | 要求 |
| --- | --- |
| `v` | 整数 `1` |
| `request_id` | 8–64 个 ASCII 字母、数字、`-` 或 `_`；每条新请求使用新 ID |
| `action` | `notify`、`shutdown` 或 `restart` |
| `expires_at` | Unix 时间戳（秒）；必须在未来，默认最多提前 300 秒 |
| `message` | 仅 `notify`，且必须是非空字符串 |
| `title` | 仅 `notify`，可选 |

示例仅展示消息格式。实际发送前将 `expires_at` 替换为当前 Unix 时间加 60 秒，并生成新的 `request_id`：

```json
{
  "v": 1,
  "request_id": "notice_000001",
  "action": "notify",
  "expires_at": 2000000000,
  "title": "CloverLink",
  "message": "媒体库维护即将开始。"
}
```

重复字段、未知字段、尾随内容、超过限制的负载以及过期、retained 或重复请求会被拒绝。Agent 在副作用之前记录去重 ID；记录失败时不执行命令。去重依赖时钟和可写的程序目录，不构成绝对防重放保证。

## 响应

`cloverlink/<id>/response` 上的响应包含 `v`、`request_id` 和 `status`，失败时附带机器可读的 `code`，例如 `expired`、`duplicate_request`、`shutdown_disabled`、`restart_disabled` 或 `notification_failed`。能关联到有效请求 ID 时才可依赖 `request_id` 匹配；不能把无响应当成成功。

- `accepted`：电源请求已受理，不代表操作已执行。
- `succeeded`：通知或模拟电源操作的提示已经提交桌面 API，不代表实际看见或听见通知。
- `failed`：命令被拒绝或处理失败。

真实关机、重启由系统接受后，程序不另外声明操作已经完成。两类电源请求不会并行执行。MQTT QoS 1 也不等同于端到端只执行一次。
