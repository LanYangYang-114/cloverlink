<div align="center">

# CloverLink

[简体中文](README.md) | English

Manage your Windows and Linux computers from Home Assistant.

</div>

CloverLink connects Windows and Linux computers to Home Assistant over MQTT. It is designed for personal computers and home theater PCs (HTPCs). It runs in the current user's graphical desktop session without a system service or administrator privileges.

- **Availability:** Check whether the device is online in Home Assistant.
- **Desktop notifications:** Send notifications from Home Assistant to the current user's desktop.
- **Remote shutdown and restart:** Shut down or restart the computer from Home Assistant.

## Quick start

Enable the [MQTT integration](https://www.home-assistant.io/integrations/mqtt) in Home Assistant and connect it to an MQTT broker. We recommend [Mosquitto Broker](https://github.com/home-assistant/apps/tree/master/mosquitto). Put CloverLink in a permanent folder you can write to, then run it from a terminal in your desktop session:

```bash
# Linux
./cloverlink start
```

```powershell
# Windows
.\cloverlink.exe start
```

If there is no configuration file, follow the prompts to set up MQTT. The generated `cloverlink.toml` and runtime data are stored next to the executable.

`start` runs CloverLink in the current terminal without setting up automatic startup. To run it automatically whenever you sign in to your desktop, replace `start` with `install` in the command above. Use `stats` to check its status and `uninstall` to remove the login startup entry.

## Screenshots

**Home Assistant device page**

![CloverLink device page in Home Assistant](assets/home-assistant-device.png)

**Automation example using device connectivity**

![Home Assistant automation triggered by a change in device connectivity](assets/home-assistant-automation.png)

## Documentation

- [Deployment and configuration](docs/deployment-guide.md)
- [MQTT and Home Assistant](docs/mqtt.md)
- [Command protocol](docs/protocol.md)
- [Security and permissions](docs/security.md)
- [Project layout and development checks](docs/development-plan.md)
