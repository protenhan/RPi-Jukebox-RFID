import json
import logging
import queue
import threading
from typing import Any, Optional

import paho.mqtt.client as paho_mqtt

import jukebox.cfghandler
import jukebox.plugs as plugs
import jukebox.publishing
import jukebox.publishing.subscriber

from .mqtt_command_alias import legacy_mqtt_cmd, mqtt_cmd
from .mqtt_const import Mqtt_Attributes, topics_to_send
from .utils import (
    get_args,
    get_client_id,
    get_command,
    get_current_time_milli,
    get_kwargs,
    get_rpc_command,
    map_repeat_mode,
)

logger = logging.getLogger("jb.mqtt")
cfg = jukebox.cfghandler.get_handler("jukebox")

base_topic = cfg.setndefault("mqtt", "base_topic", value="phoniebox-dev").strip("/")
mqtt_enabled = cfg.setndefault('mqtt', 'enable', value=False) is True
legacy_support_enabled = cfg.setndefault("mqtt", "enable_legacy", value=True)

#: Longest pause between two connection attempts
RECONNECT_MAX_DELAY_SEC = 30
#: Commands waiting for execution. Further commands are dropped
COMMAND_QUEUE_SIZE = 100
#: How often the threads check if they have to stop
STOP_CHECK_INTERVAL_SEC = 1


class MQTT(threading.Thread):
    """
    Publish the Phoniebox state via MQTT and execute the commands received via MQTT

    There is one instance for the lifetime of the Jukebox. The MQTT client connects and reconnects in its own
    network thread, which only calls the ``_on_*`` callbacks. Commands run in a separate thread: a slow command in
    the network thread would delay the keepalive messages until the broker drops the connection.
    """

    def __init__(self, client: paho_mqtt.Client):
        super().__init__(name="MqttClient", daemon=True)
        self._mqtt_client = client
        self._available_cmds = mqtt_cmd
        if legacy_support_enabled:
            logger.info("Supporting legacy MQTT commands.")
            self._available_cmds = {**mqtt_cmd, **legacy_mqtt_cmd}

        # Last value of every attribute. Used by this thread and by the network thread
        self._attributes: dict = {}
        self._attributes_lock = threading.RLock()

        self._keep_running = True
        self._commands: queue.Queue = queue.Queue(maxsize=COMMAND_QUEUE_SIZE)
        self._command_thread = threading.Thread(target=self._run_commands, name="MqttCommands", daemon=True)

        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.message_callback_add(f"{base_topic}/cmd/#", self._on_cmd)

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        """Announce the Phoniebox after every (re-)connect: the broker may have published the last will meanwhile."""
        if reason_code.is_failure:
            logger.error(f"MQTT broker refused the connection: {reason_code}")
            return
        logger.info(f"Connected to the MQTT broker with base topic '{base_topic}'")
        client.subscribe(f"{base_topic}/cmd/#", 0)
        self._publish("state", "online", qos=1, retain=True)
        self._publish("version", jukebox.version(), qos=1, retain=True)  # type: ignore
        with self._attributes_lock:
            for topic, attribute in self._attributes.items():
                self._publish(topic, attribute["value"])

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        if self._keep_running:
            logger.warning(f"Lost the connection to the MQTT broker, reconnecting: {reason_code}")

    def _on_cmd(self, client, userdata, msg):
        """Queue a command for the command thread."""
        try:
            self._commands.put_nowait((get_command(msg.topic, base_topic), msg.payload))
        except queue.Full:
            logger.error(f'Too many waiting MQTT commands. Dropped "{msg.topic}"')

    def _run_commands(self):
        while self._keep_running:
            try:
                cmd, payload = self._commands.get(timeout=STOP_CHECK_INTERVAL_SEC)
            except queue.Empty:
                continue
            self._execute_cmd(cmd, payload)

    def _execute_cmd(self, cmd: str, raw_payload: bytes):
        try:
            payload = raw_payload.decode("utf-8")
            logger.debug(f'Received MQTT command "{cmd}" with payload "{payload}"')
            config = self._available_cmds.get(cmd)
            if not config:
                logger.warning(f'No configuration found for MQTT command "{cmd}"')
                return

            rpc = get_rpc_command(config)
            args = get_args(config, payload)
            kwargs = get_kwargs(config, payload)

            if rpc is None:
                logger.warning(f'No RPC call configured for MQTT command "{cmd}"')
                return

            package = rpc.get("package")
            plugin = rpc.get("plugin")
            method = rpc.get("method")

            if package is None:
                raise ValueError(
                    f'Missing "package" attribute for MQTT command "{cmd}"'
                )
            elif plugin is None:
                raise ValueError(f'Missing "plugin" attribute for MQTT command "{cmd}"')
            elif method is None:
                raise ValueError(f'Missing "method" attribute for MQTT command "{cmd}"')
            else:
                logger.info(
                    f'Executing MQTT command "{cmd}" with package="{package}",'
                    + f'plugin="{plugin}", method="{method}", args={args}, kwargs={kwargs}'
                )
                plugs.call_ignore_errors(
                    package=package,
                    plugin=plugin,
                    method=method,
                    args=args,
                    kwargs=kwargs,
                )
        except Exception as e:
            logger.error(
                f"Ignoring failed call for MQTT command '{cmd}': {e}", exc_info=True
            )

    def _publish(self, topic: str, payload: Any, *, qos=0, retain=False):
        """Publish a message via MQTT. Skipped while disconnected: connecting publishes the current state."""
        if not self._mqtt_client.is_connected():
            return
        logger.debug(
            f'Publishing to topic "{topic}" with payload "{payload}", qos={qos}, retain={retain}'
        )
        self._mqtt_client.publish(
            topic=f"{base_topic}/{topic}",
            payload=json.dumps(payload),
            qos=qos,
            retain=retain,
        )

    def _send_throttled(
        self, topic: str, payload: Any, *, min_time_skip=500, qos=0, retain=False
    ):
        """Send an MQTT message throttled unless value has changed."""
        now = get_current_time_milli()

        with self._attributes_lock:
            # While disconnected, always keep the latest value for the next connect
            if topic in self._attributes and self._mqtt_client.is_connected():
                prev = self._attributes[topic]
                time_since_last_update = now - prev["last_update"]
                if prev["value"] == payload and time_since_last_update < 30000:
                    return
                if prev["value"] != payload and time_since_last_update < min_time_skip:
                    return

            logger.debug(
                f'Sending throttled message for topic "{topic}" with payload "{payload}"'
            )
            self._attributes[topic] = {"value": payload, "last_update": now}
            self._publish(topic, payload, retain=retain, qos=qos)

    def _send_player_state(self, payload: Any):
        """Map player state data."""
        self._send_throttled(Mqtt_Attributes.STATE.value, payload["state"])
        for attr in ["title", "artist", "elapsed", "duration", "track", "file"]:
            if attr in payload:
                self._send_throttled(Mqtt_Attributes[attr.upper()].value, payload[attr])

        self._send_throttled(Mqtt_Attributes.RANDOM.value, payload.get("random") == "1")

        repeat_active = bool(payload.get("repeat") == "1")
        self._send_throttled(Mqtt_Attributes.REPEAT.value, repeat_active)
        self._send_throttled(
            Mqtt_Attributes.REPEAT_MODE.value,
            map_repeat_mode(repeat_active, payload.get("single") == "1"),
        )

    def _send_volume(self, payload: Any):
        """Map volume data."""
        logger.debug(f"Sending volume update with payload: {payload}")
        if legacy_support_enabled:
            self._send_throttled(Mqtt_Attributes.VOLUME.value, payload.get("volume"))
            self._send_throttled(Mqtt_Attributes.MUTE.value, bool(payload.get("mute")))
        self._send_throttled("status/player/volume", payload.get("volume"))
        self._send_throttled("status/player/mute", bool(payload.get("mute")))

    def run(self) -> None:
        """Main loop of the MQTT thread."""
        logger.info("Starting MQTT Thread")
        self._command_thread.start()

        sub = jukebox.publishing.subscriber.Subscriber(topics_to_send)
        while self._keep_running:
            try:
                topic, payload = sub.receive(timeout=STOP_CHECK_INTERVAL_SEC)
            except queue.Empty:
                continue
            try:
                if topic == "volume.level":
                    self._send_volume(payload)
                elif topic == "playerstatus":
                    self._send_player_state(payload)
            except Exception as e:
                logger.error(f"Could not publish '{topic}' via MQTT: {e.__class__.__name__}: {e}")
        sub.close()
        logger.info("Exiting MQTT Thread")

    def stop(self):
        """Announce the shutdown, disconnect and stop all MQTT threads."""
        logger.info("Stopping MQTT Thread")
        self._keep_running = False
        if self._mqtt_client.is_connected():
            # The broker does not publish the last will after a regular disconnect
            self._mqtt_client.publish(
                topic=f"{base_topic}/state", payload=json.dumps("offline"), qos=1, retain=True
            ).wait_for_publish(timeout=2)
        self._mqtt_client.disconnect()
        self._mqtt_client.loop_stop()


mqtt: Optional[MQTT] = None


@plugs.initialize
def initialize():
    """Set up the MQTT client and connect in the background."""
    global mqtt

    if not mqtt_enabled:
        logger.info("MQTT client is disabled")
        return

    client_id = get_client_id(cfg.getn("mqtt", "client_id", default=None))
    username = cfg.setndefault("mqtt", "username", value="phoniebox-dev")
    password = cfg.setndefault("mqtt", "password", value="phoniebox-dev")
    host = cfg.setndefault("mqtt", "host", value="127.0.0.1")
    port = cfg.setndefault("mqtt", "port", value=1883)

    logger.info(
        f"Initializing MQTT client with client_id={client_id}, username={username}, host={host}, port={port}"
    )
    client = paho_mqtt.Client(paho_mqtt.CallbackAPIVersion.VERSION2, client_id=client_id)
    client.username_pw_set(username=username, password=password)
    client.will_set(
        topic=f"{base_topic}/state", payload=json.dumps("offline"), qos=1, retain=True
    )
    client.reconnect_delay_set(max_delay=RECONNECT_MAX_DELAY_SEC)
    # The broker may not be reachable yet, e.g. while the Wi-Fi still connects after boot.
    # The network thread retries until it is.
    client.connect_async(host, port, 60)

    mqtt = MQTT(client)
    mqtt.start()
    client.loop_start()


@plugs.atexit
def atexit(signal_id: int, **ignored_kwargs):
    if mqtt is not None:
        mqtt.stop()
        logger.info("MQTT client stopped and disconnected")
