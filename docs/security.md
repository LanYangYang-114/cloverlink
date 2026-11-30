# 安全与权限

## Broker 是信任边界

能发布设备命令的 MQTT 客户端可以发通知，并可能在启用后请求关机或重启。因此应使用独立账户、精确 ACL、可信 TLS 证书和可靠的系统时钟。不要将 Broker 暴露给不可信网络；明文 MQTT 不保护密码和命令内容。

| 客户端 | 允许订阅 | 允许发布 |
| --- | --- | --- |
| CloverLink 设备 | 本机 `command`；配置的 HA birth 主题 | 本机 `availability`、`state`、`response`；本机 Discovery 主题 |
| Home Assistant | 所管理设备的设备状态、响应及 Discovery | 所管理设备的 `command`；HA birth 主题 |

主题格式见 [MQTT 文档](mqtt.md)。按需授予其它客户端最小权限；不要给普通客户端发布其它设备的命令或 Discovery 的权限。

## 凭据与本地边界

- 首次配置将密码以明文写入可执行文件旁的 `cloverlink.toml`。不要把含真实密码的配置写进仓库、日志或命令行参数。
- 使用当前图形桌面的普通账户。配置、自启动项和可执行文件不应允许其他用户修改；程序不要求安装目录设置特定 ACL 或 Unix 权限。
- 本地状态、停止和通知 IPC 限制本机访问；不提供任意命令执行、远程 Shell 或通用权限提升。不跨到另一用户的桌面投递通知。

## 真实电源操作

真实关机和重启分别由 `shutdown.enabled` 与 `shutdown.restart_enabled` 控制，还需关闭模拟模式并获得操作系统授权。Linux 使用 logind，不弹出 polkit 授权提示；Windows 需要当前账户已有 `SeShutdownPrivilege`。注册自启动不会授予这些权利。

关闭对应真实操作时，先将相应的启用开关设为 `false` 或恢复 `mock = true`，然后重启进程。停止 Agent、禁用自启动或移除通知身份不会删除配置、身份或命令记录。Linux 授权与回退见[部署指南](deployment-guide.md#linux-授权真实关机或重启)；不要为 CloverLink 授予 root、免密 sudo 或忽略系统抑制锁的权限。
