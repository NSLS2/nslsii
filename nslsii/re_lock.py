from dataclasses import dataclass, asdict
from threading import Event, Thread
import json
import time
import os
import socket
import logging
from uuid import uuid4

from redis import Redis, RedisError
from redis.exceptions import (
    ConnectionError as RedisConnectionError,
    TimeoutError as RedisTimeoutError
)

RE_LOCK_KEY = "bluesky:runengine:lock"
RE_LOCK_MD_DEFAULT_RENEWAL = 10

# Lua scripts for atomic Redis operations
_UPDATE_METADATA_IF_OWNER = """
if redis.call('HGET', KEYS[1], 'token') ~= ARGV[1] then
    return 0
end
redis.call('HSET', KEYS[1], 'metadata', ARGV[2])
return 1
"""
_ACQUIRE_LOCK_AND_UPDATE_METADATA = """
if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end

redis.call('HSET', KEYS[1], 
    'token', ARGV[1],
    'metadata', ARGV[2]
)
return 1
"""
_RELEASE_LOCK_AND_DELETE_METADATA = """
if redis.call('HGET', KEYS[1], 'token') ~= ARGV[1] then
    return 0
end

redis.call('DEL', KEYS[1])
return 1
"""

logger = logging.getLogger(__name__)


class RELockBusy(RuntimeError):
    """The lock is held by another RunEngine instance."""


class RELockLost(RuntimeError):
    """The lock was previously held but has been lost."""


@dataclass(frozen=True, kw_only=True)
class RELockMetadata:
    hostname: str
    pid: int
    acquired_at: float
    snapshot_time: float
    renewal_interval: float
    last_transition: tuple[str, str, float] | None

    def format_status(self) -> str:
        """Format metadata into readable string"""
        last_transition = "None recorded"
        if self.last_transition is not None:
            old, new, at = self.last_transition
            last_transition = f"{old} ➜ {new} at {time.ctime(at)}"
        metadata_age = time.time() - self.snapshot_time
        rows = {
            "Owner:": f"{self.hostname} (PID {self.pid})",
            "Acquired:": time.ctime(self.acquired_at),
            "Last check-in:": f"{time.ctime(self.snapshot_time)} ({metadata_age:.0f} seconds ago)",
            "Check-in interval:": f"{self.renewal_interval:g} seconds",
            "Last RE transition:": last_transition,
        }
        width = max(map(len, rows))

        return "\n".join(f"{label:<{width}} {value}" for label, value in rows.items())

    @classmethod
    def from_json(cls, value: str | bytes) -> "RELockMetadata":
        data = json.loads(value)
        if not isinstance(data, dict):
            raise ValueError("Expected lock metadata to be a JSON object.")
        if data.get("last_transition") is not None:
            data["last_transition"] = tuple(data["last_transition"])

        return cls(**data)

    def to_json(self) -> str:
        return json.dumps(asdict(self))


class RELockManager:
    """
    Coordinate exclusive RunEngine access using a persistent Redis lock.

    The lock is acquired when a RunEngine starts executing a plan 
    (via a RunEngine state hook) and retained across pauses and 
    suspensions. A background heartbeat publishes diagnostic metadata 
    about the lock at a set interval.

    Lock ownership remains persistent until explicitly released by the
    owning manager, or manually cleared by another manager.
    """
    def __init__(
        self, 
        redis_client: Redis,
        redis_lock_key: str = RE_LOCK_KEY,
        md_renewal_interval: float = RE_LOCK_MD_DEFAULT_RENEWAL,
    ):
        self.redis_client = redis_client
        self._redis_lock_key = redis_lock_key
        self._stop_event = Event()
        self._heartbeat_thread: Thread | None = None
        if md_renewal_interval <= 0:
            raise ValueError("md_renewal_interval must be positive.")
        self._md_renewal_interval = md_renewal_interval

        self._hostname = socket.gethostname()
        self._pid = os.getpid()
        self._last_transition: tuple[str, str, float] | None = None
        self._lock_token: str | None = None

    def _make_metadata(self, acquired_at: float) -> RELockMetadata:
        """Make RELockMetadata object with manager state"""
        return RELockMetadata(
            hostname=self._hostname,
            pid=self._pid,
            acquired_at=acquired_at, 
            snapshot_time=time.time(),
            renewal_interval=self._md_renewal_interval,
            last_transition=self._last_transition,
        )

    def _update_metadata_if_owner(self, lock_token: str, acquired_at: float) -> bool:
        """Atomically update metadata only if the token matches what is in Redis"""
        return bool(self.redis_client.eval(
            _UPDATE_METADATA_IF_OWNER,
            1,
            self._redis_lock_key,
            lock_token,
            self._make_metadata(acquired_at).to_json()
        ))

    def _heartbeat(self, lock_token: str, acquired_at: float) -> None:
        """Heartbeat thread to update lock metadata"""
        while not self._stop_event.wait(self._md_renewal_interval):
            try:
                updated = self._update_metadata_if_owner(lock_token, acquired_at)
            except (RedisConnectionError, RedisTimeoutError):
                logger.exception("Unable to publish RunEngine lock metadata.")
                continue

            if not updated:
                logger.error(
                    "RunEngine lock ownership was lost. Stopping heartbeat."
                )
                return

    def owns_lock(self) -> bool:
        """Check if this manager currently owns the Redis lock"""
        if self._lock_token is None:
            return False

        return (
            self.redis_client.hget(self._redis_lock_key, "token")
            == self._lock_token.encode("utf-8")
        )

    def _get_status(self) -> str:
        """Get status of lock"""
        lock_entry = self.redis_client.hgetall(self._redis_lock_key)

        if not lock_entry:
            return "RunEngine lock is free to acquire."

        token = lock_entry.get(b'token')
        lock_md_bytes = lock_entry.get(b'metadata')

        if token is None:
            return "RunEngine lock exists but its ownership token is missing."

        token = token.decode('utf-8')
        if token == self._lock_token:
            header = "You are the current owner of the RunEngine lock."
            help_msg = ""
        else:
            header = "RunEngine lock is reserved by another RunEngine."
            help_msg = (
                "\n\n"
                "If you've confirmed the previous owner is no longer "
                "using the beamline, manually clear the reservation from IPython:\n\n"
                "   lock_manager.clear_lock()"
            )

        md_unavailable_msg = f"{header} Lock owner status is unavailable.{help_msg}"
        if lock_md_bytes is None:
            return md_unavailable_msg
        try:
            lock_md = RELockMetadata.from_json(lock_md_bytes)
            status = lock_md.format_status()
        except (ValueError, TypeError):
            logger.warning(
                "Invalid lock metadata value at Redis key %s", 
                self._redis_lock_key, 
                exc_info=True
            )
            return md_unavailable_msg

        return f"{header}\n\n{status}{help_msg}"

    def status(self) -> None:
        """Print status of lock"""
        print(self._get_status())

    def _acquire_lock(self) -> None:
        """Acquire lock, raises RELockBusy when lock is taken"""
        if self._lock_token is not None:
            raise RuntimeError(
                "This manager has an outstanding lock acquisition."
            )
        lock_token = uuid4().hex
        acquired_at = time.time()
        if not self.redis_client.eval(
            _ACQUIRE_LOCK_AND_UPDATE_METADATA,
            1,
            self._redis_lock_key,
            lock_token,
            self._make_metadata(acquired_at).to_json()
        ):
            raise RELockBusy(self._get_status())

        self._lock_token = lock_token
        self._stop_event.clear()
        heartbeat_thread = Thread(
            name="re_lock_manager_heartbeat",
            target=self._heartbeat,
            args=(lock_token, acquired_at),
            daemon=True
        )
        heartbeat_thread.start()
        self._heartbeat_thread = heartbeat_thread

    def _release_lock(self) -> None:
        """Stop the heartbeat and release the persistent Redis lock."""
        if self._lock_token is None:
            logger.warning("Lock release can't occur because the manager has no lock token.")
            return

        self._stop_event.set()
        if self._heartbeat_thread is not None:
            self._heartbeat_thread.join()

        self._heartbeat_thread = None

        try:
            released = self.redis_client.eval(
                _RELEASE_LOCK_AND_DELETE_METADATA,
                1,
                self._redis_lock_key,
                self._lock_token,
            )
        except RedisError:
            logger.exception(
                "Unable to confirm release of RunEngine lock. "
                "Manual intervention may be required."
            )
        else:
            if not released:
                logger.warning("Lock reservation was cleared or changed owners before release.")
        finally:
            self._lock_token = None

    def lock_state_hook(self, new_state, old_state) -> None:
        """
        Behavior this hook installs for each transition of the RunEngine is:
            (idle -> running): Acquire lock
            (paused | suspending -> running): Confirm manager still owns lock
            (_ -> idle): Release lock
            (_ -> panicked): Stop heartbeat, but retain lock
        """
        self._last_transition = (str(old_state), str(new_state), time.time())
        match (old_state, new_state):
            case ("idle", "running"):
                self._acquire_lock()

            case ("paused" | "suspending", "running"):
                if not self.owns_lock():
                    raise RELockLost(
                        "The RunEngine no longer possesses the lock."
                    )

            case (_, "idle"):
                if self._lock_token is not None:
                    self._release_lock()

            case (_, "panicked"):
                self._stop_event.set()
                logger.error(
                    "RunEngine entered a panicked state. "
                    "Lock retained pending operator intervention."
                )

    def clear_lock(self) -> None:
        """
        Unconditionally delete current lock and metadata values in Redis.

        This will not interrupt an executing RunEngine, and should only be used 
        after confirming that the previous owner is no longer operating.
        """
        deleted = self.redis_client.delete(self._redis_lock_key)

        if deleted:
            logger.warning(
                "RunEngine lock and metadata manually cleared from %s (PID %d).",
                self._hostname,
                self._pid
            )
