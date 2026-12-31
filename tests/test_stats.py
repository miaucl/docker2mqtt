"""Tests for the values of the container stats."""

import pytest

from docker2mqtt.const import STATS_REGISTRATION_ENTRIES
from docker2mqtt.docker2mqtt import MEM_RE, Docker2Mqtt
from docker2mqtt.docker_api import get_io_bytes, parse_io_bytes


@pytest.mark.parametrize(
    ("value", "megabytes"),
    [
        ("500B / 500B", 0.0005),
        ("2kB / 2kB", 0.002),
        ("3MB / 3MB", 3),
        ("4GB / 4GB", 4000),
        ("1MiB / 1MiB", 1.048576),
        ("1GiB / 1GiB", 1073.741824),
    ],
)
def test_stat_to_value(value: str, megabytes: float) -> None:
    """Values of the cli are converted to MB."""
    app = Docker2Mqtt.__new__(Docker2Mqtt)
    used, limit = app._stat_to_value("TEST", "probe", MEM_RE.match(value))
    app._cleanup = lambda: None  # type: ignore[method-assign]
    assert used == pytest.approx(megabytes)
    assert limit == pytest.approx(megabytes)


def test_parse_io_bytes() -> None:
    """Counters are summed over all interfaces and block devices."""
    stats = {
        "networks": {
            "eth0": {"rx_bytes": 1, "tx_bytes": 2},
            "eth1": {"rx_bytes": 10, "tx_bytes": 20},
        },
        "blkio_stats": {
            "io_service_bytes_recursive": [
                {"op": "read", "value": 3},
                {"op": "Write", "value": 4},
                {"op": "write", "value": 40},
            ]
        },
    }
    assert parse_io_bytes(stats) == {
        "netinput": 11,
        "netoutput": 22,
        "blockinput": 3,
        "blockoutput": 44,
    }


def test_parse_io_bytes_without_network_and_block() -> None:
    """A container on the host network has no counters of its own."""
    stats = {"blkio_stats": {"io_service_bytes_recursive": None}}
    assert set(parse_io_bytes(stats).values()) == {0}


def test_get_io_bytes_without_daemon(monkeypatch: pytest.MonkeyPatch) -> None:
    """An unreachable daemon gives no values."""
    monkeypatch.setenv("DOCKER_HOST", "unix:///does/not/exist")
    assert get_io_bytes("probe") is None


def test_state_classes() -> None:
    """All stats have a state class, only counters increase."""
    classes = {entry[1]: entry[5] for entry in STATS_REGISTRATION_ENTRIES}
    assert {f for f, c in classes.items() if c == "total_increasing"} == {
        "netinput",
        "netoutput",
        "blockinput",
        "blockoutput",
    }
    assert set(classes.values()) == {"measurement", "total_increasing"}
