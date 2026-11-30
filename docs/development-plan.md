# 项目结构与开发验证

CloverLink 是单 Cargo package。项目面向 Windows 和 Linux 的个人图形桌面，不提供系统级常驻服务、无人登录运行、GUI 或托盘。

| 位置 | 职责 |
| --- | --- |
| `src/main.rs`、`src/setup.rs`、`src/startup.rs` | CLI、首次配置和当前用户的图形登录自启动 |
| `src/agent.rs`、`src/config.rs`、`src/identity.rs` | 进程生命周期、TOML 配置、实例锁和持久化设备身份 |
| `src/mqtt.rs`、`src/protocol.rs` | MQTT 会话、Discovery、命令校验、限速和去重 |
| `src/ipc.rs`、`src/platform.rs` | 本地 IPC、桌面通知和电源适配 |
| `tests/` | CLI、MQTT 生命周期及 TLS 集成测试 |

## 开发检查

```bash
cargo fmt --all -- --check
cargo clippy --locked --all-targets --all-features -- -D warnings
cargo test --locked
```

自动测试使用隔离的 MQTT 测试端点和模拟电源，不接入个人 HA，不注册自启动，不执行真实关机或重启。仓库 CI 在 Windows 和 Linux 原生运行这些检查。使用 `cargo build --locked --release` 构建本机程序。

## 发布

版本号与 `Cargo.toml` 一致时，推送 `v0.1.0` 形式的 Git 标签会触发发布；预发布使用 `v0.1.0-rc.1` 形式，Cargo 版本同样需要匹配。工作流在 Windows 和 Linux 分别原生构建 x86_64 版本，全部构建成功后将 ZIP 和 tar.gz 上传到同一条 GitHub Release。压缩包包含可执行文件和许可证，不包含本机配置；不发布到其他平台。

## 桌面验收

在对应平台的桌面上，用隔离 Broker 账户和独立的测试目录验证首次配置、登录启动、正常退出、断线重连和重复实例拒绝。从 Home Assistant 发送普通通知，并在 `mock = true` 时分别按下 Shutdown 和 Restart；检查横幅、声音以及设备未关机或重启。用 `install` → 登录 → `stats` → `uninstall` 验证启动项与运行状态，Linux 另外使用 `shutdown_authorization` 检查关机授权。清理时只移除测试启动项及相应设备的 Discovery 定义。

交叉编译不能代替 Windows 或 Linux 桌面验收。真实关机、权限变更和公开发布均独立于自动测试。

### Linux 消息通知验收

在 Fedora KDE Plasma Desktop 和 Ubuntu GNOME 的图形桌面中分别验证。在当前用户的桌面终端运行下列命令，先独立检查桌面能否显示 `message` 样式的图标、播放提示音。命令不加载 CloverLink 配置，也不连接 MQTT。

```bash
gdbus call --session --dest org.freedesktop.Notifications \
  --object-path /org/freedesktop/Notifications \
  --method org.freedesktop.Notifications.Notify \
  CloverLink 0 mail-unread 'CloverLink 通知测试' '来自桌面会话的测试消息' \
  '[]' "{'sound-name': <'message-new-instant'>}" 5000
```

关闭勿扰并开启通知声音后，分别确认横幅、信封图标和提示音。若有横幅却没有声音，检查桌面的通知声音设置、输出音量和声音主题。最后从 Home Assistant 发送一条普通通知，验证 MQTT 到桌面的完整链路。
