import logging
import os
import time
from unittest.mock import patch

from bluesky import plan_stubs as bps
from bluesky.utils import RunEngineInterrupted
from redis import Redis
import pytest

from nslsii import configure_base
from nslsii.re_lock import RELockManager, RELockBusy, RELockLost, RELockMetadata

@pytest.fixture
def capture_lock_logs(caplog, monkeypatch):
    monkeypatch.setattr(logging.getLogger("nslsii"), "propagate", True)
    caplog.set_level(logging.ERROR, logger="nslsii.re_lock")
    return caplog

@pytest.fixture
def make_lock_manager():
    url = os.getenv("NSLSII_TEST_REDIS_URL")
    if not url:
        pytest.skip("Set NSLSII_TEST_REDIS_URL to run Redis integration tests")

    managers = []
    with Redis.from_url(url) as client:
        def make(**options):
            manager = RELockManager(client, **options)
            managers.append(manager)
            return manager

        try:
            yield make
        finally:
            keys = set()
            for manager in managers:
                manager._stop_event.set()
                if manager._heartbeat_thread is not None:
                    manager._heartbeat_thread.join()

                keys.add(manager._redis_lock_key)

            if keys:
                client.delete(*keys)

def test_re_lock_acquire_and_release_with_plan(RE, make_lock_manager):
    re_manager_1 = make_lock_manager()
    re_manager_2 = make_lock_manager()
    RE.state_hook = re_manager_1.lock_state_hook

    def plan():
        assert RE.state == "running"
        assert re_manager_1.owns_lock()
        yield from bps.null()

    assert not re_manager_1.owns_lock()
    RE(plan())

    assert not re_manager_1.owns_lock()

    re_manager_2._acquire_lock()
    assert re_manager_2.owns_lock()

def test_re_lock_contention(make_lock_manager):
    lock_manager_1, lock_manager_2 = make_lock_manager(), make_lock_manager()

    lock_manager_1._acquire_lock()
    assert lock_manager_1.owns_lock()
    with pytest.raises(RELockBusy):
        lock_manager_2._acquire_lock()
    lock_manager_1._release_lock()

    lock_manager_2._acquire_lock()
    with pytest.raises(RELockBusy):
        lock_manager_1._acquire_lock()

def test_re_lock_contention_with_plan(RE, make_lock_manager):
    lock_manager_1, lock_manager_2 = make_lock_manager(), make_lock_manager()

    lock_manager_1._acquire_lock()
    RE.state_hook = lock_manager_2.lock_state_hook

    def plan():
        pytest.fail("Plan executed without acquiring lock")
        yield from bps.null()

    with pytest.raises(RELockBusy):
        RE(plan())

    assert RE.state == "idle"
    assert lock_manager_1.owns_lock()
    assert not lock_manager_2.owns_lock()

    lock_manager_1._release_lock()
    RE(bps.null())

def test_re_lock_retained_with_paused_state(RE, make_lock_manager):
    lock_manager = make_lock_manager()
    RE.state_hook = lock_manager.lock_state_hook

    def pause_plan():
        token = lock_manager._lock_token
        yield from bps.checkpoint()
        yield from bps.pause()
        assert lock_manager.owns_lock()
        assert lock_manager._lock_token == token

    with pytest.raises(RunEngineInterrupted):
        RE(pause_plan())

    try:
        assert RE.state == "paused"
        assert lock_manager.owns_lock()

        RE.resume()
        assert RE.state == "idle"
        assert not lock_manager.owns_lock()
    finally:
        if RE.state == "paused":
            RE.abort()

def test_re_lock_double_acquire_raises_error(make_lock_manager):
    lock_manager = make_lock_manager()

    lock_manager._acquire_lock()
    assert lock_manager.owns_lock()

    with pytest.raises(RuntimeError, match="outstanding lock acquisition"):
        lock_manager._acquire_lock()

def test_re_lock_last_transition_capture(RE, make_lock_manager):
    lock_manager = make_lock_manager()
    RE.state_hook = lock_manager.lock_state_hook
    start = time.time()

    def plan():
        yield from bps.null()
        old, new, at = lock_manager._last_transition
        assert (old, new) == ("idle", "running")
        assert start <= at <= time.time()

    RE(plan())
    old, new, at = lock_manager._last_transition
    assert (old, new) == ("running", "idle")
    assert start <= at <= time.time()

def test_re_lock_correct_metadata_in_redis(RE, make_lock_manager):
    lock_manager = make_lock_manager(md_renewal_interval=15)
    RE.state_hook = lock_manager.lock_state_hook
    start = time.time()

    def plan():
        yield from bps.null()
        assert lock_manager.owns_lock()
        lock_md_bytes = lock_manager.redis_client.hget(lock_manager._redis_lock_key, 'metadata')
        lock_md = RELockMetadata.from_json(lock_md_bytes)
        assert lock_manager._hostname == lock_md.hostname
        assert lock_manager._pid == lock_md.pid
        assert lock_manager._md_renewal_interval == lock_md.renewal_interval == 15
        assert start <= lock_md.snapshot_time <= time.time()
        assert start <= lock_md.acquired_at <= time.time()

    RE(plan())

def test_re_lock_heartbeat_stops_on_lost_lock(make_lock_manager, capture_lock_logs):
    lock_manager_1 = make_lock_manager(md_renewal_interval=0.05)
    lock_manager_2 = make_lock_manager()

    lock_manager_1._acquire_lock()
    lock_manager_2.clear_lock()
    lock_manager_1._heartbeat_thread.join(timeout=2)
    assert not lock_manager_1._heartbeat_thread.is_alive()
    assert not lock_manager_1.owns_lock()

    assert any(
        record.levelno == logging.ERROR
        and "lock ownership was lost" in record.getMessage()
        for record in capture_lock_logs.records
    )

def test_re_lock_retained_on_panic(make_lock_manager, capture_lock_logs):
    lock_manager_1, lock_manager_2 = make_lock_manager(), make_lock_manager()

    lock_manager_1.lock_state_hook("running", "idle")
    assert lock_manager_1.owns_lock()

    lock_manager_1.lock_state_hook("panicked", "running")

    lock_manager_1._heartbeat_thread.join(timeout=2)

    assert not lock_manager_1._heartbeat_thread.is_alive()
    assert lock_manager_1.owns_lock()

    with pytest.raises(RELockBusy):
        lock_manager_2._acquire_lock()

    assert any(
        record.levelno == logging.ERROR
        and "panicked" in record.getMessage()
        for record in capture_lock_logs.records
    )

def test_re_lock_previous_owner_cannot_modify_new_owner_md(make_lock_manager):
    lock_manager_1, lock_manager_2 = make_lock_manager(), make_lock_manager()

    lock_manager_1._acquire_lock()
    old_token = lock_manager_1._lock_token
    lock_manager_2.clear_lock()
    lock_manager_2._acquire_lock()

    assert not lock_manager_1.owns_lock()
    assert lock_manager_2.owns_lock()

    raw_lock_md = lock_manager_2.redis_client.hget(lock_manager_1._redis_lock_key, 'metadata')
    lock_md_before = RELockMetadata.from_json(raw_lock_md)
    
    assert not lock_manager_1._update_metadata_if_owner(old_token, 0.0)
    lock_manager_1._release_lock()
    assert lock_manager_2.owns_lock()

    raw_lock_md = lock_manager_2.redis_client.hget(lock_manager_2._redis_lock_key, 'metadata')
    lock_md_after = RELockMetadata.from_json(raw_lock_md)
    assert lock_md_before.acquired_at == lock_md_after.acquired_at

def test_re_lock_released_after_plan_failure(RE, make_lock_manager):
    lock_manager_1, lock_manager_2 = make_lock_manager(), make_lock_manager()
    RE.state_hook = lock_manager_1.lock_state_hook

    def plan():
        yield from bps.null()
        raise RuntimeError("Plan failure")

    with pytest.raises(RuntimeError, match="Plan failure"):
        RE(plan())

    assert not lock_manager_1.owns_lock()

    lock_manager_2._acquire_lock()
    assert lock_manager_2.owns_lock()

def test_re_lock_lost_during_pause(RE, make_lock_manager):
    lock_manager_1 = make_lock_manager()
    lock_manager_2 = make_lock_manager()
    RE.state_hook = lock_manager_1.lock_state_hook

    with pytest.raises(RunEngineInterrupted):
        RE(bps.pause())

    lock_manager_2.clear_lock()
    lock_manager_2._acquire_lock()

    with pytest.raises(RELockLost):
        RE.resume()

    assert lock_manager_2.owns_lock()
    assert not lock_manager_1.owns_lock()

@pytest.mark.parametrize("action", ["stop", "abort"])
def test_re_lock_released_after_termination(RE, make_lock_manager, action):
    lock_manager_1, lock_manager_2 = make_lock_manager(), make_lock_manager()
    RE.state_hook = lock_manager_1.lock_state_hook

    with pytest.raises(RunEngineInterrupted):
        RE(bps.pause())

    assert lock_manager_1.owns_lock()

    getattr(RE, action)()

    assert RE.state == "idle"

    lock_manager_2._acquire_lock()
    assert lock_manager_2.owns_lock()

def test_re_lock_successful_metadata_update(make_lock_manager):
    lock_manager = make_lock_manager()
    lock_manager._acquire_lock()

    client, key = lock_manager.redis_client, lock_manager._redis_lock_key

    before = RELockMetadata.from_json(client.hget(key, 'metadata'))
    transition = ("running", "pausing", time.time())
    lock_manager._last_transition = transition

    assert lock_manager._update_metadata_if_owner(
        lock_manager._lock_token,
        before.acquired_at
    )

    after = RELockMetadata.from_json(client.hget(key, 'metadata'))

    assert after.last_transition == transition
    assert after.acquired_at == before.acquired_at
    assert after.snapshot_time >= before.snapshot_time
    assert lock_manager.owns_lock()

@pytest.mark.parametrize("enabled", [True, False])
def test_configure_base_integration(enabled, monkeypatch):
    monkeypatch.setenv("BEAMLINE_ACRONYM", "XXX")
    user_ns = {}
    
    with (
        patch("nslsii.open_redis_client"),
        patch("redis_json_dict.RedisJSONDict", return_value={}),
    ):
        names = configure_base(
            user_ns,
            redis_url="localhost",
            enable_re_lock=enabled,
            bec=False,
            magics=False,
            mpl=False,
            configure_logging=False,
            pbar=False,
            ipython_logging=False
        )

    if enabled:
        assert "lock_manager" in names
        assert isinstance(user_ns["lock_manager"], RELockManager)
        assert user_ns["RE"].state_hook == user_ns["lock_manager"].lock_state_hook
    else:
        assert "lock_manager" not in names
        assert "lock_manager" not in user_ns
        assert user_ns["RE"].state_hook is None
