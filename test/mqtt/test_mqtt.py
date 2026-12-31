import importlib
import json
import sys
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

import jukebox.cfghandler
import jukebox.plugs as plugs

BASE = 'phoniebox-test'
SUCCESS = SimpleNamespace(is_failure=False)
REFUSED = SimpleNamespace(is_failure=True)


@pytest.fixture
def module(monkeypatch):
    monkeypatch.setattr(plugs, 'ALLOW_DIRECT_IMPORTS', True)
    module = sys.modules.get('components.mqtt') or importlib.import_module('components.mqtt')
    monkeypatch.setattr(module, 'base_topic', BASE)
    monkeypatch.setattr(module, 'mqtt', None)
    monkeypatch.setattr(module, 'STOP_CHECK_INTERVAL_SEC', 0.05)
    return module


class FakeClient:
    """Records what is published. ``connected`` is the state of the connection"""

    def __init__(self):
        self.connected = False
        self.published = []
        self.calls = []

    def is_connected(self):
        return self.connected

    def publish(self, topic, payload, qos=0, retain=False):
        self.published.append((topic, json.loads(payload), retain))
        return Mock()

    def __getattr__(self, name):
        return lambda *args, **kwargs: self.calls.append((name, args))


@pytest.fixture
def client():
    return FakeClient()


@pytest.fixture
def bridge(module, client):
    return module.MQTT(client)


def connect(bridge, client):
    client.connected = True
    client.published.clear()
    bridge._on_connect(client, None, None, SUCCESS, None)


def message(topic, payload=b''):
    return SimpleNamespace(topic=topic, payload=payload)


def test_every_connect_announces_the_box_and_subscribes_again(bridge, client):
    for _ in range(3):
        connect(bridge, client)

        assert (f'{BASE}/state', 'online', True) in client.published
    assert client.calls.count(('subscribe', (f'{BASE}/cmd/#', 0))) == 3


def test_connecting_starts_no_threads(bridge, client):
    before = threading.active_count()

    for _ in range(3):
        connect(bridge, client)

    assert threading.active_count() == before


def test_refused_connection_is_not_announced(bridge, client):
    bridge._on_connect(client, None, None, REFUSED, None)

    assert client.published == []
    assert not any(name == 'subscribe' for name, _ in client.calls)


def test_connect_publishes_the_latest_values_from_while_disconnected(bridge, client):
    bridge._send_volume({'volume': 10, 'mute': False})
    bridge._send_volume({'volume': 30, 'mute': False})
    assert client.published == []

    connect(bridge, client)

    assert (f'{BASE}/status/player/volume', 30, False) in client.published


def test_unchanged_values_are_not_repeated(bridge, client):
    connect(bridge, client)
    client.published.clear()

    bridge._send_throttled('attribute/title', 'Song')
    bridge._send_throttled('attribute/title', 'Song')

    assert client.published == [(f'{BASE}/attribute/title', 'Song', False)]


def test_attributes_are_not_shared_between_instances(module):
    first, second = module.MQTT(FakeClient()), module.MQTT(FakeClient())

    first._send_throttled('attribute/title', 'Song')

    assert second._attributes == {}


def test_commands_do_not_block_the_network_thread(module, bridge, client, monkeypatch):
    release, executed = threading.Event(), threading.Event()

    def slow_call(**kwargs):
        release.wait(2)
        executed.set()

    monkeypatch.setattr(module.plugs, 'call_ignore_errors', slow_call)
    bridge._command_thread.start()

    bridge._on_cmd(client, None, message(f'{BASE}/cmd/play'))

    assert not executed.is_set()
    release.set()
    assert executed.wait(2)
    bridge.stop()


def test_commands_run_in_order_and_survive_invalid_payloads(module, bridge, client, monkeypatch):
    calls, done = [], threading.Event()

    def call(**kwargs):
        calls.append((kwargs['method'], kwargs['args'], kwargs['kwargs']))
        if kwargs['method'] == 'pause':
            done.set()

    monkeypatch.setattr(module.plugs, 'call_ignore_errors', call)
    for topic, payload in [('set_volume', b'{"volume": 20}'), ('set_volume', b'no json'),
                           ('play', b'\xff'), ('unknown', b''), ('pause', b'')]:
        bridge._on_cmd(client, None, message(f'{BASE}/cmd/{topic}', payload))
    bridge._command_thread.start()

    assert done.wait(2)
    bridge.stop()
    assert calls == [('set_volume', None, {'volume': 20}), ('pause', None, None)]


def test_full_command_queue_drops_commands(module, client, monkeypatch):
    monkeypatch.setattr(module, 'COMMAND_QUEUE_SIZE', 1)
    bridge = module.MQTT(client)

    bridge._on_cmd(client, None, message(f'{BASE}/cmd/play'))
    bridge._on_cmd(client, None, message(f'{BASE}/cmd/pause'))

    assert bridge._commands.qsize() == 1


def test_stop_announces_offline_before_disconnecting(bridge, client):
    connect(bridge, client)

    bridge.stop()

    assert client.published[-1] == (f'{BASE}/state', 'offline', True)
    assert [name for name, _ in client.calls][-2:] == ['disconnect', 'loop_stop']


def test_stop_while_disconnected(bridge, client):
    bridge.stop()

    assert client.published == []
    assert ('disconnect', ()) in client.calls


def test_exit_without_a_client(module):
    module.atexit(signal_id=15)


def test_initialize_survives_an_unreachable_broker(module, monkeypatch):
    cfg = jukebox.cfghandler.ConfigHandler('mqtt_test')
    # Nothing listens on the discard port
    cfg.config_dict({'mqtt': {'host': '127.0.0.1', 'port': 9}})
    monkeypatch.setattr(module, 'cfg', cfg)
    monkeypatch.setattr(module, 'mqtt_enabled', True)

    module.initialize()

    assert module.mqtt.is_alive()
    module.atexit(signal_id=15)
    module.mqtt.join(2)
    assert not module.mqtt.is_alive()


@pytest.mark.parametrize('configured', [None, '', 'phoniebox-future3'])
def test_client_id_defaults_to_the_hardware_address(module, monkeypatch, configured):
    monkeypatch.setattr('uuid.getnode', lambda: 0xb827eb000001)

    assert module.get_client_id(configured) == 'phoniebox-b827eb000001'


def test_configured_client_id_is_kept(module):
    assert module.get_client_id('phoniebox-anna') == 'phoniebox-anna'


@pytest.mark.parametrize('base', ['phoniebox', 'home/phoniebox/anna'])
def test_command_name_with_any_base_topic(module, base):
    assert module.get_command(f'{base}/cmd/play', base) == 'play'
