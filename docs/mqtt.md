# MQTT 与 Home Assistant

CloverLink 使用 MQTT 3.1.1。以下为默认主题；`cloverlink` 与 `homeassistant` 前缀可分别在配置中更改。`<id>` 是设备 ID，可用 `cloverlink stats` 查询。

| 主题 | 方向（相对 CloverLink） | QoS | Retained | 用途 |
| --- | --- | --- | --- | --- |
| `cloverlink/<id>/availability` | 发布 | 1 | 是 | `online` / `offline`；遗嘱为 `offline` |
| `cloverlink/<id>/state` | 发布 | 0 | 是 | 连接、通知可用性、运行时长、出站路由 IP、简要故障 |
| `cloverlink/<id>/command` | 订阅 | 1 | 否 | 严格 JSON 命令，见[命令协议](protocol.md) |
| `cloverlink/<id>/response` | 发布 | 1 | 否 | 命令的受理或处理结果 |
| `homeassistant/status` | 订阅 | 1 | 由 HA 决定 | 收到 `online` 后刷新设备公告 |

连接后，程序先订阅命令主题并发布 Discovery，再发布 `online`。正常退出主动发布 `offline`，异常断开由 Broker 遗嘱处理，因此离线显示可能有延迟。停进程、断网和关机都会导致设备不可用；不能以 `offline` 作为关机完成的证明。

## 自动发现

启用 Discovery 后，设备会发布以下完整配置主题，均为 QoS 1、retained：

```text
homeassistant/button/<id>/shutdown/config
homeassistant/button/<id>/restart/config
homeassistant/notify/<id>/notify/config
homeassistant/sensor/<id>/status/config
homeassistant/binary_sensor/<id>/connectivity/config
homeassistant/sensor/<id>/ip_address/config
homeassistant/text/<id>/toast/config
```

在 Home Assistant 的 MQTT 集成中找到 CloverLink 设备并使用其通知实体，或向 Toast 文本实体输入并提交消息。`Shutdown` 和 `Restart` 按钮分别由 `shutdown.enabled` 和 `shutdown.restart_enabled` 控制，关闭时对应按钮不可用；通知实体还依赖 Agent 报告桌面通知可用。Discovery 开关不关闭 Agent 的命令订阅。

如果要从 HA 移除设备，先停止该实例并记录它的设备 ID、前缀及对应完整主题，再逐个向这些 Discovery 主题发布空的 retained 消息。不要用通配符清理整个 HA 前缀。停止 CloverLink 或关闭 Discovery 不会自动删除 Broker 已保留的设备定义。
