# 部署与配置

## 前置条件

- Windows 或 Linux 图形桌面；使用实际登录的普通用户运行。Linux 需要当前用户的 D-Bus 会话总线，通知还需要桌面通知服务。
- 已配置 Home Assistant 的 MQTT 集成。每台设备使用独立 Broker 账户；权限见[安全指南](security.md)。
- 从源码构建时，安装 Rust stable 和平台构建工具，在仓库根目录运行 `cargo build --locked --release`。产物在 `target/release/`：Linux 为 `cloverlink`，Windows 为 `cloverlink.exe`。

## 使用命令

将可执行文件放在当前用户可写的固定位置。从图形桌面终端运行；下表中的 `cloverlink` 可替换成 Linux 的 `./cloverlink` 或 Windows PowerShell 的 `.\cloverlink.exe`。

| 命令 | 行为 |
| --- | --- |
| `cloverlink start` | 启动一次，在当前终端运行。不会安装或更新自启动；按 Ctrl+C 请求正常退出 |
| `cloverlink install` | 安装当前用户的登录自启动。下次图形登录生效，不立即启动；想现在运行可用 `start` |
| `cloverlink uninstall` | 备份并移除本程序与当前配置对应的登录项，随后尝试正常停止此程序目录中的运行实例。保留配置、凭据和数据 |
| `cloverlink stats` | 查看运行状态、MQTT、通知可用性、设备 ID 和服务安装状态；Linux 还报告关机授权 |

首次运行 `start` 或 `install` 并且配置不存在时，会提示输入 Broker 地址、TLS、端口和可选账号密码；密码不会回显。TLS 默认开启；需要自签 CA 时可填入可信的 PEM 路径。验证 MQTT 连接成功后，程序将连接信息（含密码）写入 `cloverlink.toml` 并完成当前命令；后续直接读已有配置。

## 登录自启动与回退

| 平台 | 安装范围 |
| --- | --- |
| Linux | 在 `${XDG_CONFIG_HOME:-$HOME/.config}/autostart/` 写入 `cloverlink.desktop`，不打开终端 |
| Windows | 写入 `HKCU\Software\Microsoft\Windows\CurrentVersion\Run` 的 `CloverLink` 值；图形登录时控制台可能短暂闪过，后台实例不保留窗口 |

`install` 不安装系统级服务、不提升权限。启动项记录可执行文件和配置的绝对路径；在移动文件前，先用原路径卸载，再在新位置安装。已有不同内容的同名启动项不会被覆盖或删除。`uninstall` 先保存启动项备份并打印路径；恢复时可从原位置重新执行 `install`。Windows 的 Run 命令长度有限，超出时可缩短路径。

`stats` 中，`running` 表示通过本地 IPC 确认有实例运行；IPC 无法访问时它为 `false`，`last_error` 会说明未确认。`service_installed` 表示找到与当前程序和配置匹配的登录项；冲突或无法读取时为 `null`，可查看 `service_installation` / `installation_error`。登记不代表系统启动应用开关已开启，Windows 可在系统启动应用设置中确认。

## 通知

Windows 上启用了通知的 `start` / `install` 会按需准备当前用户的 `CloverLink.Agent` Toast 身份，不覆盖未知的同名注册。`uninstall` 只移除登录启动项，保留该通知身份。

Home Assistant 发送的普通通知使用 `message` 样式。各样式请求的图标和音效如下：

| 样式 | Windows 音效 | Linux 图标 | Linux 音效 |
| --- | --- | --- | --- |
| `info` | `Default` | `dialog-information` | `dialog-information` |
| `message` | `IM` | `mail-unread` | `message-new-instant` |
| `warning` | `Mail` | `dialog-warning` | `dialog-warning` |
| `error` | `Reminder` | `dialog-error` | `dialog-error` |

四种样式都请求显示 5 秒，不指定紧急度。Windows 上由 `notify-rust` 将该时长转换为 `Short`，而不是强制显示 5 秒。Linux 上是否能显示所请求的图标、播放所请求的音效，取决于桌面环境和主题。

程序不附带音效文件。可通过 Home Assistant 的通知实体发送消息来验证通知。

通知提交成功不等于看到横幅或听到提示音。请检查系统通知权限、声音、勿扰模式和通知中心。Linux 的展示、图标、声音和停留时间由桌面通知守护进程处理。

## 配置与数据

Windows 和 Linux 默认均从可执行文件旁读取 `cloverlink.toml`，与终端当前目录无关。可以让首次运行生成配置，也可以编辑[配置模板](../cloverlink.toml)的副本后放到可执行文件旁。MQTT 地址、端口、用户名和密码都在配置的 `[mqtt]` 中；请勿提交含真实密码的本机副本。

同一份可执行程序的 `--config` 只覆盖 TOML 路径，不隔离运行数据或实例，例如 `cloverlink --config /path/to/cloverlink.toml start`。相对 CA 路径按配置所在目录解析。`device.name` 默认取主机名，修改名称不改变设备身份。

`identity`（设备身份）、`requests.json`（命令去重记录）、运行锁、Linux IPC 套接字和自启动卸载备份均直接放在可执行文件所在目录，不另建应用数据目录。更新程序时保留 `cloverlink.toml`、`identity` 和 `requests.json`。如需迁移现有安装，先停止旧实例，将原有配置、`identity` 和 `requests.json` 复制到新位置并验证，再清理旧目录；不要把同一身份复制给不同设备。

如果旧部署使用 `config.toml`，并且已配置登录自启动，请先从原可执行文件运行 `cloverlink --config <旧配置路径> uninstall`，移除指向旧配置的启动项。确认旧实例已退出后，将原配置改名为 `cloverlink.toml`，保留 `identity` 和 `requests.json`，再按需运行 `install`。也可以保留旧文件名，继续用 `--config` 显式指定。

## 电源操作

`Shutdown`（关机）和 `Restart`（重启电脑）是 Home Assistant 上的两个独立按钮，默认都关闭。可先用模拟模式验证：

```toml
[shutdown]
enabled = true          # 启用 Shutdown
restart_enabled = true  # 启用 Restart；只开需要的按钮即可
mock = true
```

保存后重新启动 CloverLink。模拟模式只提交桌面通知，不访问系统电源接口；因此需保留 `notifications.enabled = true`。真实操作需要将 `mock` 改成 `false`，并获得操作系统授权。Windows 的桌面账户必须拥有 `SeShutdownPrivilege`；不要为此以管理员身份运行 CloverLink。`install` 只注册登录自启动，不授予电源权限。

### Linux 授权真实关机或重启

CloverLink 以普通桌面用户调用系统总线上的 logind。它先检查 `CanPowerOff`（关机）或 `CanReboot`（重启），只在返回 `yes` 时提交非交互式请求，不会弹出提权或密码窗口。

1. **先检查当前桌面账户。** 在 Fedora KDE 或 Ubuntu GNOME 的图形桌面终端以同一普通账户运行下面的查询。只检查权限，不会触发关机或重启。如果已返回 `yes`，无需添加 polkit 规则。

   ```bash
   busctl --system call org.freedesktop.login1 /org/freedesktop/login1 org.freedesktop.login1.Manager CanPowerOff
   # 仅在要启用 Restart 时另查：
   busctl --system call org.freedesktop.login1 /org/freedesktop/login1 org.freedesktop.login1.Manager CanReboot
   ```

2. **需要时由管理员补充最小权限。** 如果默认策略返回 `challenge` 或 `no`，可用 `sudoedit /etc/polkit-1/rules.d/49-cloverlink-power.rules` 创建一条限定用户名、活动本地会话和操作的规则。将 `YOUR_DESKTOP_USERNAME` 替换为桌面终端 `id -un` 的输出。只需要关机时保持重启行注释；如果只需要重启，从 `actions` 移除 `power-off` 并取消 `reboot` 一行的注释。

   ```javascript
   polkit.addRule(function (action, subject) {
       var actions = [
           "org.freedesktop.login1.power-off",
           // "org.freedesktop.login1.reboot",
       ];
       if (subject.user === "YOUR_DESKTOP_USERNAME" && subject.local && subject.active &&
           actions.indexOf(action.id) !== -1) {
           return polkit.Result.YES;
       }
   });
   ```

   规则授权的是该用户活动本地会话内的进程，不是特定可执行文件；不要写成全员放行。示例不授权多用户会话或绕过抑制锁。运行查询复核权限；若自启进程仍不被识别为活动本地会话，先检查桌面登录与 logind 会话，不要通过 `sudo` 启动程序。

3. **验证和撤销。** Linux 的 `./cloverlink stats` 提供 `shutdown_authorization`。`checked_in_running_agent: true` 表示结果来自正在运行的进程；`authorized: true` 表示已启用关机、已关闭模拟模式且 `CanPowerOff` 返回 `yes`。`authorized: null` 表示无法确认。此字段只检查关机，不代替重启的 `CanReboot` 查询。系统随后仍可因会话变化或抑制锁拒绝电源请求。撤销时恢复 `mock = true` 或关闭对应按钮，再重启 CloverLink；若不再需要自建的 polkit 规则，可将其移除。

上游参考：[logind D-Bus 接口](https://www.freedesktop.org/software/systemd/man/latest/org.freedesktop.login1.html)、[polkit 规则](https://polkit.pages.freedesktop.org/polkit/polkit.8.html)。
