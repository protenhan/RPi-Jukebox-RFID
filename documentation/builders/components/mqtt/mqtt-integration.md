# MQTT Integration

The MQTT integration allows you to control your Phoniebox via the MQTT protocol. This feature enables not only MQTT
control but also integration with home automation systems like Home Assistant.

## Configuration

Set the corresponding setting in `shared\settings\jukebox.yaml` to activate this feature.

``` yaml
modules:
    named:
        ...
        mqtt: mqtt
...
mqtt:
    enable: true
    # The prefix for the mqtt topic: {base_topic}/{topic}. Must be different for every Phoniebox
    base_topic: phoniebox-dev
    # Enable support for legacy commands. Only needed for compatiblity to previous phoniebox mqtt integration.
    enable_legacy: false
    # Optional: the client id used in communication with the MQTT broker. Must be different for every Phoniebox.
    # Leave it out to use an id derived from the hardware address
    # client_id: phoniebox-kitchen
    # The username to authenticate against the broker
    username: phoniebox-dev
    # The password to authenticate against the broker
    password: phoniebox-dev
    # The host name or IP address of your mqtt broker
    host: 127.0.0.1
    # The port number of the mqtt broker. The default is 1883
    port: 1883
```

### Several Phonieboxes

Give every Phoniebox its own `base_topic`, e.g. `phoniebox-anna` and `phoniebox-ben`. Otherwise the boxes overwrite
each other's state and all of them execute every command.

If you set a `client_id`, it must be unique, too. A broker disconnects a Phoniebox as soon as another one connects with
the same `client_id`, so both of them lose their connection again and again.

### Connection

The Phoniebox connects in the background and retries until the broker is reachable, at least every 30 seconds.
The retained topic `{base_topic}/state` is `"online"` while it is connected and `"offline"` otherwise.

If the connection is still unstable, turn off the Wi-Fi power management in `shared/settings/jukebox.yaml`:

``` yaml
host:
  wlan_power:
    disable_power_down: true
```

## Usage in Home Assistant

Home Assistant does not have a native MQTT Media Player integration. To integrate Phoniebox into Home Assistant, you
can use the Universal Media Player configuration in combination with the Home Assistant MQTT service.

There is also an HACS addon adding Phoniebox as Media Player [Hass Phoniebox](https://github.com/c0un7-z3r0/hass-phoniebox).
