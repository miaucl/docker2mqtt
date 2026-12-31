"""docker2mqtt const."""

# Env config
import re
import socket

from .type_definitions import Docker2MqttConfig

LOG_LEVEL_DEFAULT = 4
DESTROYED_CONTAINER_TTL_DEFAULT = 24 * 60 * 60  # s
DISCOVERY_DEFAULT = ["homeassistant"]
HOMEASSISTANT_PREFIX_DEFAULT = "homeassistant"
HOMEASSISTANT_SINGLE_DEVICE_DEFAULT = False
MQTT_CLIENT_ID_DEFAULT = "docker2mqtt"
MQTT_PORT_DEFAULT = 1883
MQTT_TIMEOUT_DEFAULT = 30  # s
MQTT_TOPIC_PREFIX_DEFAULT = "docker"
MQTT_QOS_DEFAULT = 1
CONTAINER_WHITELIST: list[str] = []
CONTAINER_BLACKLIST: list[str] = []
EVENTS_DEFAULT = False
STATS_DEFAULT = False
STATS_RECORD_SECONDS_DEFAULT = 30  # s

# Const
WATCHED_EVENTS = (
    "create",
    "destroy",
    "die",
    "pause",
    "rename",
    "start",
    "stop",
    "unpause",
    "health_status: unhealthy",
    "health_status: healthy",
)
MAX_QUEUE_SIZE = 100
# Time to receive the retained messages before stale containers are removed
STALE_CLEANUP_DELAY = 10  # s
DOCKER_EVENTS_CMD = [
    "docker",
    "events",
    "-f",
    "type=container",
    "--format",
    "{{json .}}",
]
DOCKER_PS_CMD = ["docker", "ps", "-a", "--format", "{{json .}}"]
DOCKER_STATS_CMD = ["docker", "stats", "--format", "{{json .}}"]
DOCKER_INSPECT_HEALTH_CMD = [
    "docker",
    "inspect",
    "--format",
    # A container which has not been started yet has a healthcheck but no status
    "{{if .State.Health}}{{.State.Health.Status}}"
    "{{else}}{{with .Config.Healthcheck}}{{if .Test}}"
    '{{if ne (index .Test 0) "NONE"}}starting{{end}}'
    "{{end}}{{end}}{{end}}",
]
DOCKER_SOCKET = "unix:///var/run/docker.sock"
DOCKER_API_TIMEOUT = 2  # s
BYTES_PER_UNIT = {
    "B": 1,
    "kB": 1000,
    "KB": 1000,
    "MB": 1000**2,
    "GB": 1000**3,
    "TB": 1000**4,
    "KiB": 1024,
    "MiB": 1024**2,
    "GiB": 1024**3,
    "TiB": 1024**4,
}
DOCKER_VERSION_CMD = ["docker", "--version"]
# Compose creates the replacement of a container as `<short id>_<name>` and renames it
TEMPORARY_CONTAINER_NAME = re.compile(r"^[0-9a-f]{12}_")
INVALID_HA_TOPIC_CHARS = re.compile(r"[^a-zA-Z0-9_-]")
ANSI_ESCAPE = re.compile(r"\x1B\[[0-?]*[ -/]*[@-~]")
# fmt: off
STATS_REGISTRATION_ENTRIES = [
    # label,field,device_class,unit,icon,state_class
    ('CPU',                     'cpu',              None,           '%',    'mdi:chip', 'measurement'),
    ('Memory',                  'memoryused',       'data_size',    'MB',   'mdi:memory', 'measurement'),
    ('Network Input',           'netinput',         'data_size',    'MB',   'mdi:download-network', 'total_increasing'),
    ('Network Output',          'netoutput',        'data_size',    'MB',   'mdi:upload-network', 'total_increasing'),
    ('Network Input Rate',      'netinputrate',     'data_rate',    'MB/s', 'mdi:download-network-outline', 'measurement'),
    ('Network Output Rate',     'netoutputrate',    'data_rate',    'MB/s', 'mdi:upload-network-outline', 'measurement'),
    ('Block Input',             'blockinput',       'data_size',    'MB',   'mdi:database-arrow-up', 'total_increasing'),
    ('Block Output',            'blockoutput',      'data_size',    'MB',   'mdi:database-arrow-down', 'total_increasing'),
    ('Block Input Rate',        'blockinputrate',   'data_rate',    'MB/s', 'mdi:database-arrow-up-outline', 'measurement'),
    ('Block Output Rate',       'blockoutputrate',  'data_rate',    'MB/s', 'mdi:database-arrow-down-outline', 'measurement'),
]
# fmt: on
# fmt: off
EVENTS_REGISTRATION_ENTRIES = [
    # label,field,device_class,payload_on,payload_off
    ('State',  'state',  'running', 'on',       'off'),
    ('Health', 'health', None,      'healthy',  'unhealthy'),
]
# fmt: on

DEFAULT_CONFIG = Docker2MqttConfig(
    {
        "log_level": LOG_LEVEL_DEFAULT,
        "destroyed_container_ttl": DESTROYED_CONTAINER_TTL_DEFAULT,
        "discovery": DISCOVERY_DEFAULT,
        "homeassistant_prefix": HOMEASSISTANT_PREFIX_DEFAULT,
        "homeassistant_single_device": HOMEASSISTANT_SINGLE_DEVICE_DEFAULT,
        "docker2mqtt_hostname": socket.gethostname(),
        "mqtt_client_id": MQTT_CLIENT_ID_DEFAULT,
        "mqtt_user": "",
        "mqtt_password": "",
        "mqtt_host": "",
        "mqtt_port": MQTT_PORT_DEFAULT,
        "mqtt_timeout": MQTT_TIMEOUT_DEFAULT,
        "mqtt_topic_prefix": MQTT_TOPIC_PREFIX_DEFAULT,
        "mqtt_qos": MQTT_QOS_DEFAULT,
        "container_whitelist": CONTAINER_WHITELIST,
        "container_blacklist": CONTAINER_BLACKLIST,
        "enable_events": EVENTS_DEFAULT,
        "enable_stats": STATS_DEFAULT,
        "stats_record_seconds": STATS_RECORD_SECONDS_DEFAULT,
    }
)
