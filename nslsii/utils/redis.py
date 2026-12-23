import os
import tomllib
from pathlib import Path
from typing import Literal

from redis import Redis

# Beamlines whose endstations share one Redis namespace.
_beamline_aliases = {
    "sst1": "sst",
    "sst2": "sst",
}


def normalize_beamline(beamline: str) -> str:
    """Lowercase a beamline acronym and collapse aliases (e.g. ``sst1`` -> ``sst``)."""
    beamline = beamline.lower()
    return _beamline_aliases.get(beamline, beamline)


def md_redis_prefix(beamline: str, endstation: str | None = None) -> str:
    """
    Redis key prefix for RunEngine metadata at a beamline (and optional endstation).

    ``sync-experiment`` writes metadata under this prefix and ``configure_base``
    reads it back, so both must derive it here. The ``-md-`` segment keeps
    ``RedisJSONDict`` from scanning unrelated keys stored in the same database.
    """
    beamline = normalize_beamline(beamline)
    if endstation:
        return f"{beamline}-{endstation.lower()}-md-"
    return f"{beamline}-md-"


def get_beamline_env() -> tuple[str | None, str | None]:
    """``BEAMLINE_ACRONYM`` and ``ENDSTATION_ACRONYM`` from the environment."""
    return os.getenv("BEAMLINE_ACRONYM"), os.getenv("ENDSTATION_ACRONYM")


def open_redis_service(
    service: Literal["metadata", "apikey"] = "metadata", *, endstation: str | None = None,
) -> Redis:
    """Open a managed service from BLUESKY_REDIS_CONFIG_PATH or /etc/bluesky/bluesky_redis_config.toml."""
    path = Path(os.environ.get("BLUESKY_REDIS_CONFIG_PATH", "/etc/bluesky/bluesky_redis_config.toml"))
    with path.open("rb") as stream:
        config = tomllib.load(stream)

    station = endstation or get_beamline_env()[1]
    station = station.lower() if station else "default"
    section = "redis"
    try:
        stations = config[section]
        if station not in stations:
            station = "default"
        section = f"redis.{station}.{service}"
        entry = stations[station][service]
        redis_url = entry["host"]
        redis_port = entry["port"]
        redis_db = entry["db"]
        redis_ssl = entry["ssl"]
        password_file = Path(entry["password_file"])
    except KeyError as exc:
        raise KeyError(f"{path}: missing {exc.args[0]!r} in configuration for [{section}]") from None
    password = password_file.read_text(encoding="utf-8").rstrip("\r\n")
    return Redis(host=redis_url, port=redis_port, ssl=redis_ssl, db=redis_db, password=password)


def open_redis_client(
    redis_url: str,
    redis_port: int | None = None,
    redis_ssl: bool | None = None,
    *,
    redis_db: int | None = None,
) -> Redis:
    """Connect directly to a host without consulting the managed configuration."""
    redis_ssl = False if redis_ssl is None else redis_ssl
    redis_db = 0 if redis_db is None else redis_db
    if redis_port is None:
        redis_port = int(os.environ.get("REDIS_PORT", 6380 if redis_ssl else 6379))
    password = None
    if redis_ssl:
        password = os.getenv("REDIS_PASSWORD")
        if not password:
            password_file = Path(os.environ.get("REDIS_SECRET_FILE", "/etc/bluesky/redis.secret"))
            password = password_file.read_text(encoding="utf-8").strip()

    return Redis(host=redis_url, port=redis_port, ssl=redis_ssl, db=redis_db, password=password)
