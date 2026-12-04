import asyncio
import time

import bluesky.plan_stubs as bps
import pytest
from bluesky.run_engine import call_in_bluesky_event_loop
from bluesky.utils import RunEngineInterrupted
from ophyd_async.core import (
    LazyMock,
    callback_on_mock_put,
    get_mock_put,
    init_devices,
    set_mock_put_proceeds,
    set_mock_value,
)

from nslsii.ophyd_async.devices import (
    Eurotherm3k,
    Eurotherm3kControlMode,
    Eurotherm3kLoop,
)

PREFIX = "XF:28ID1-ES{ET:05}"


@pytest.mark.asyncio
async def test_pvs_are_addressed():
    async with init_devices(mock=True):
        dev = Eurotherm3k(PREFIX, name="et")
    # child loop signals compose under <prefix>LOOPn:
    assert dev.loop1.setpoint.source == f"mock+ca://{PREFIX}LOOP1:SP:RBV"
    assert dev.loop1.readback.source == f"mock+ca://{PREFIX}LOOP1:PV:RBV"
    assert dev.loop2.setpoint.source == f"mock+ca://{PREFIX}LOOP2:SP:RBV"
    # global signal sits directly under the prefix
    assert dev.programmer_status.source == f"mock+ca://{PREFIX}PROGSTAT:RBV"


@pytest.mark.asyncio
async def test_format_tags_route_signals():
    async with init_devices(mock=True):
        dev = Eurotherm3k(PREFIX, name="et")
    reading = await dev.read()
    config = await dev.read_configuration()
    # HINTED readbacks (merged from both loop CHILDren) appear in read()
    assert "et-loop1" in reading
    assert "et-loop2" in reading
    # CONFIG signals appear in read_configuration()
    assert "et-loop1-ramp_rate" in config


@pytest.mark.asyncio
async def test_control_mode_enum_roundtrip():
    async with init_devices(mock=True):
        dev = Eurotherm3k(PREFIX, name="et")
    await dev.loop1.control_mode.set(Eurotherm3kControlMode.MANUAL)
    assert await dev.loop1.control_mode.get_value() is Eurotherm3kControlMode.MANUAL


@pytest.mark.asyncio
async def test_set_commands_setpoint_and_settles():
    async with init_devices(mock=True):
        dev = Eurotherm3k(PREFIX, name="et")
    await dev.loop1.set(300.0)
    get_mock_put(dev.loop1.setpoint).assert_called_once_with(300.0)
    location = await dev.loop1.locate()
    assert location["setpoint"] == 300.0
    assert location["readback"] == 300.0


@pytest.mark.asyncio
async def test_stop_holds_setpoint_at_current_readback():
    """Stopping mid-move (pause, suspend, abort, end of plan) holds at the current
    temperature instead of carrying on to the target."""
    loop = Eurotherm3kLoop(f"{PREFIX}LOOP1:", name="et-loop1")
    await loop.connect(mock=LazyMock())
    set_mock_value(loop.readback, 20.0)
    move = loop.set(300.0)
    await asyncio.sleep(0.1)
    set_mock_value(loop.readback, 85.0)
    await loop.stop()
    assert get_mock_put(loop.setpoint).call_args_list[-1].args == (85.0,)
    with pytest.raises(Exception):  # RuntimeError on ophyd-async 0.21, StoppedError on 0.22
        await move


async def _held_mid_move(loop: Eurotherm3kLoop):
    """Start a move to 300 from 20, then let the readback reach 85 part-way."""
    await loop.connect(mock=LazyMock())
    set_mock_value(loop.readback, 20.0)
    move = asyncio.ensure_future(loop.set(300.0))
    await asyncio.sleep(0.1)
    set_mock_value(loop.readback, 85.0)
    return move


@pytest.mark.asyncio
async def test_resume_reapplies_setpoint_replaced_by_pause():
    """As the RunEngine pauses: stop() then pause() in its run task; resume() later."""
    loop = Eurotherm3kLoop(f"{PREFIX}LOOP1:", name="et-loop1")
    move = await _held_mid_move(loop)
    await loop.stop()
    loop.pause()
    assert await loop.setpoint.get_value() == 85.0
    await asyncio.ensure_future(loop.resume())  # RE.resume() runs it as its own task
    assert await loop.setpoint.get_value() == 300.0
    with pytest.raises(Exception):
        await move


@pytest.mark.asyncio
async def test_resume_ignores_hold_left_by_an_earlier_plan():
    """A hold from an earlier plan's end-of-plan stop (another run task) must not be
    re-applied when a later plan that never set the loop is paused and resumed."""
    loop = Eurotherm3kLoop(f"{PREFIX}LOOP1:", name="et-loop1")
    move = await _held_mid_move(loop)
    await asyncio.ensure_future(loop.stop())  # the earlier plan's run task
    loop.pause()  # the later plan's run task: no stop() for this loop
    await loop.resume()
    assert await loop.setpoint.get_value() == 85.0
    with pytest.raises(Exception):
        await move


@pytest.mark.asyncio
async def test_resume_keeps_setpoint_changed_while_paused():
    loop = Eurotherm3kLoop(f"{PREFIX}LOOP1:", name="et-loop1")
    move = await _held_mid_move(loop)
    await loop.stop()
    loop.pause()
    await loop.setpoint.set(25.0)  # operator cools it down while paused
    await loop.resume()
    assert await loop.setpoint.get_value() == 25.0
    with pytest.raises(Exception):
        await move


@pytest.mark.asyncio
async def test_set_holds_in_band_for_settle_time():
    """With settle_time > 0, set() waits the hold time even if the readback is
    already in band and stops updating -- and must not block until move_timeout."""
    loop = Eurotherm3kLoop(f"{PREFIX}LOOP1:", name="et-loop1")
    await loop.connect(mock=LazyMock())
    loop.tolerance = 1.0
    loop.settle_time = 0.2
    loop.move_timeout = 5.0
    # already in band and stable (no further updates arrive)
    set_mock_value(loop.readback, 300.0)
    start = time.monotonic()
    await loop.set(300.0)
    elapsed = time.monotonic() - start
    # waited ~settle_time, and crucially did NOT hang until move_timeout
    assert 0.2 <= elapsed < 5.0
    get_mock_put(loop.setpoint).assert_called_once_with(300.0)


@pytest.mark.asyncio
async def test_set_restarts_settle_time_after_out_of_band_excursion():
    loop = Eurotherm3kLoop(f"{PREFIX}LOOP1:", name="et-loop1")
    await loop.connect(mock=LazyMock())
    loop.tolerance = 1.0
    loop.settle_time = 0.2
    loop.move_timeout = 5.0
    set_mock_value(loop.readback, 300.0)

    async def make_excursion() -> None:
        await asyncio.sleep(loop.settle_time / 2)
        set_mock_value(loop.readback, 0.0)
        await asyncio.sleep(0)
        set_mock_value(loop.readback, 300.0)

    excursion_task: asyncio.Task[None] | None = None

    def start_excursion(value: float) -> None:
        nonlocal excursion_task
        excursion_task = asyncio.create_task(make_excursion())

    callback_on_mock_put(loop.setpoint, start_excursion)
    start = time.monotonic()
    await loop.set(300.0)
    elapsed = time.monotonic() - start
    assert excursion_task is not None
    await excursion_task
    assert 0.3 <= elapsed < 5.0
    get_mock_put(loop.setpoint).assert_called_once_with(300.0)


@pytest.mark.asyncio
async def test_set_times_out_if_never_in_band():
    loop = Eurotherm3kLoop(f"{PREFIX}LOOP1:", name="et-loop1")
    await loop.connect(mock=LazyMock())
    loop.tolerance = 0.5
    loop.move_timeout = 0.3  # keep the test fast
    set_mock_value(loop.readback, 0.0)  # stays far from 300
    with pytest.raises(TimeoutError):
        await loop.set(300.0)


@pytest.mark.asyncio
async def test_set_times_out_if_setpoint_put_never_completes():
    """A stalled setpoint put is bounded by move_timeout, even with the readback
    already in band."""
    loop = Eurotherm3kLoop(f"{PREFIX}LOOP1:", name="et-loop1")
    await loop.connect(mock=LazyMock())
    loop.tolerance = 0.5
    loop.move_timeout = 0.3
    set_mock_value(loop.readback, 300.0)
    set_mock_put_proceeds(loop.setpoint, False)
    move = asyncio.ensure_future(loop.set(300.0))
    done, _ = await asyncio.wait({move}, timeout=5.0)
    assert move in done, "set() hung past move_timeout on a stalled setpoint put"
    assert isinstance(move.exception(), TimeoutError)


@pytest.mark.asyncio
async def test_recipe_select_write_and_readback_are_separate_pvs():
    """RECSEL and RECSEL:RBV have different enum choices in the IOC, so they
    cannot be one SignalRW."""
    async with init_devices(mock=True):
        dev = Eurotherm3k(PREFIX, name="et")
    assert dev.recipe_select.source == f"mock+ca://{PREFIX}RECSEL"
    assert dev.recipe_select_readback.source == f"mock+ca://{PREFIX}RECSEL:RBV"
    await dev.recipe_select.set("1")
    get_mock_put(dev.recipe_select).assert_called_once_with("1")
    assert f"{dev.name}-recipe_select_readback" in await dev.read_configuration()


# Legacy PDF eurotherm3k (pdf-profile-collection/startup/16-eurotherm_HAB.py):
# each component -> the ophyd-async signal that must address the same PV.
_LEGACY_PV_MAP = {
    "setpoint": ("loop1", "setpoint", "LOOP1:SP:RBV"),
    "readback": ("loop1", "readback", "LOOP1:PV:RBV"),
    "working": ("loop1", "working_setpoint", "LOOP1:WSP:RBV"),
    "output": ("loop1", "output", "LOOP1:O:RBV"),
    "ramprate": ("loop1", "ramp_rate", "LOOP1:RR:RBV"),
    "manual_mode": ("loop1", "control_mode", "LOOP1:MAN:RBV"),
    "autotune": ("loop1", "autotune", "LOOP1:AUTOTUNE:RBV"),
}


@pytest.mark.asyncio
async def test_legacy_pv_surface_equivalence():
    """Every PV of the legacy PDF eurotherm3k is addressed identically here."""
    async with init_devices(mock=True):
        dev = Eurotherm3k(PREFIX, name="et")
    for _legacy, (loop, attr, suffix) in _LEGACY_PV_MAP.items():
        signal = getattr(getattr(dev, loop), attr)
        assert signal.source == f"mock+ca://{PREFIX}{suffix}"


def test_runengine_pause_holds_and_resume_reapplies(RE):
    """Through a real RunEngine: pausing mid-heat holds at the readback, resuming
    restores the target, and the end of the plan holds again."""
    loop = Eurotherm3kLoop(f"{PREFIX}LOOP1:", name="et_loop1")
    call_in_bluesky_event_loop(loop.connect(mock=LazyMock()))
    set_mock_value(loop.readback, 85.0)  # never reaches 300: still heating

    def plan():
        yield from bps.abs_set(loop, 300.0, group="heat")
        yield from bps.sleep(0.2)
        yield from bps.checkpoint()
        yield from bps.pause()

    with pytest.raises(RunEngineInterrupted):
        RE(plan())
    RE.resume()
    puts = [c.args[0] for c in get_mock_put(loop.setpoint).call_args_list]
    assert puts == [300.0, 85.0, 300.0, 85.0]  # move, pause hold, resume, end of plan
