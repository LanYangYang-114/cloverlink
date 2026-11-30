<div align="center">

# CloverLink

简体中文 | [English](README_en.md)

在 Home Assistant 中管理你的 Windows 和 Linux 电脑。

</div>

CloverLink 让 Windows 和 Linux 电脑通过 MQTT 接入 Home Assistant，适用于个人电脑和家庭影院电脑（HTPC）。程序在当前用户的图形桌面会话中运行，无需安装系统服务，也不需要管理员权限。

- **在线状态**：从 Home Assistant 查看设备在线状态。
- **桌面通知**：从 Home Assistant 向当前用户的桌面发送通知。
- **远程关机和重启**：从 Home Assistant 关机或重启电脑。

## 快速开始

需在 Home Assistant 中启用 [MQTT 集成](https://www.home-assistant.io/integrations/mqtt) 并连接到 MQTT Broker，推荐使用 [Mosquitto Broker](https://github.com/home-assistant/apps/tree/master/mosquitto)。将 CloverLink 放在当前用户可写的固定目录，然后在图形桌面的终端中运行：

```bash
# Linux
./cloverlink start
```

```powershell
# Windows
.\cloverlink.exe start
```

没有配置文件时，按提示完成 MQTT 设置。生成的 `cloverlink.toml` 和运行数据都保存在可执行文件旁。

`start` 在当前终端运行程序，不会设置自启动。若希望每次登录桌面时自动运行，用 `install` 替换上面命令中的 `start`。用 `stats` 查看运行状态，用 `uninstall` 移除登录自启动。

## 截图

**Home Assistant 设备页面**

![CloverLink 在 Home Assistant 中的设备页面](assets/home-assistant-device.png)

**基于设备连通性的自动化示例**

![在 Home Assistant 中用设备连通性变化触发自动化](assets/home-assistant-automation.png)

## 文档

- [部署与配置](docs/deployment-guide.md)
- [MQTT 与 Home Assistant](docs/mqtt.md)
- [命令协议](docs/protocol.md)
- [安全与权限](docs/security.md)
- [项目结构与开发验证](docs/development-plan.md)
