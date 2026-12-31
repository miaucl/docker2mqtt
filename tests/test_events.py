"""Tests for the handling of docker events."""

from collections.abc import Iterator
import json
from queue import Queue
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from docker2mqtt.docker2mqtt import Docker2Mqtt

TEMPORARY = "0123456789ab_probe"


@pytest.fixture
def app() -> Iterator[Docker2Mqtt]:
    """Create an instance without mqtt, docker and threads."""
    instance = Docker2Mqtt.__new__(Docker2Mqtt)
    instance.cfg = {  # type: ignore[typeddict-item]
        "discovery": ["homeassistant"],
        "container_whitelist": [],
        "container_blacklist": [],
        "homeassistant_single_device": False,
        "docker2mqtt_hostname": "host",
        "mqtt_topic_prefix": "docker",
        "mqtt_qos": 1,
    }
    instance.docker_version = "1"
    instance.b_events = True
    instance.events_topic = "events/{}"
    instance.stats_topic = "stats/{}"
    instance.homeassistant_discovery_binary_sensor_topic = "binary/{}"
    instance.homeassistant_discovery_sensor_topic = "sensor/{}"
    instance.docker_events = Queue()
    instance.known_event_containers = {}
    instance.pending_destroy_operations = {}
    with (
        patch.object(instance, "_mqtt_send", MagicMock()),
        patch.object(instance, "_get_container_health", return_value=None),
    ):
        yield instance
        # There is no connection to clean up when the instance is deleted
        instance._cleanup = lambda: None  # type: ignore[method-assign]


def feed(app: Docker2Mqtt, action: str, name: str, **attributes: str) -> None:
    """Process a docker event."""
    actor = {"Attributes": {"name": name, "image": "image:1", **attributes}}
    app.docker_events.put(json.dumps({"Action": action, "Actor": actor}))
    app._handle_events_queue()


def published(app: Docker2Mqtt) -> list[tuple[str, Any]]:
    """Get the published messages."""
    mock: MagicMock = app._mqtt_send  # type: ignore[assignment]
    return [(c.args[0], c.args[1]) for c in mock.call_args_list]


def test_recreate_by_compose(app: Docker2Mqtt) -> None:
    """The temporary name is ignored and the new container is kept."""
    feed(app, "create", "probe")
    app._mqtt_send.reset_mock()  # type: ignore[attr-defined]

    feed(app, "create", TEMPORARY)
    assert not published(app)

    for action in ("stop", "die", "destroy"):
        feed(app, action, "probe")
    feed(app, "rename", "probe", oldName=f"/{TEMPORARY}")
    feed(app, "start", "probe")

    assert list(app.known_event_containers) == ["probe"]
    assert app.known_event_containers["probe"]["state"] == "on"
    assert not app.pending_destroy_operations
    assert not [t for t, _ in published(app) if TEMPORARY in t]


def test_rename_to_temporary_name(app: Docker2Mqtt) -> None:
    """Renaming a container aside changes nothing."""
    feed(app, "create", "probe")
    app._mqtt_send.reset_mock()  # type: ignore[attr-defined]
    feed(app, "rename", TEMPORARY, oldName="/probe")
    feed(app, "destroy", TEMPORARY)
    assert not published(app)
    assert list(app.known_event_containers) == ["probe"]


def test_no_health_entity_without_healthcheck(app: Docker2Mqtt) -> None:
    """Only the removal of the entity is sent."""
    feed(app, "create", "probe")
    messages = dict(published(app))
    assert messages["binary/probe_health_events"] == ""
    assert json.loads(messages["binary/probe_state_events"])["name"] == "State"


def test_health_entity_with_healthcheck(app: Docker2Mqtt) -> None:
    """A healthcheck adds the entity."""
    app._get_container_health.return_value = "starting"  # type: ignore[attr-defined]
    feed(app, "create", "probe")
    messages = dict(published(app))
    assert json.loads(messages["binary/probe_health_events"])["name"] == "Health"
