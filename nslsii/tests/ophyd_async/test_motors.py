from enum import Enum
from typing import Annotated

import bluesky.plan_stubs as bps
import pytest
from bluesky.run_engine import call_in_bluesky_event_loop
from ophyd_async.core import init_devices, set_mock_value
from ophyd_async.epics.motor import Motor

from nslsii.ophyd_async.devices import (
    EnumPositionMotor,
    AxisSuffix,
    KBMirror,
    MotorizedStage,
    XYPitchRollYawStage,
    XYStage,
    XYThetaStage,
    XYZPitchRollYawStage,
    XYZStage,
    XYZThetaStage,
    XZStage,
    YZStage,
)

PREFIX = "XF:31ID1-ES{Stg:1-Ax:"


@pytest.mark.parametrize(
    "stage_cls, axes",
    [(XYStage, ("x", "y")), (XZStage, ("x", "z")), (YZStage, ("y", "z")), (XYZStage, ("x", "y", "z"))],
)
def test_stage_axes_and_pv_names(stage_cls: type[MotorizedStage], axes: tuple[str, ...]):
    stage = stage_cls(PREFIX, name="stage")
    assert tuple(stage.axes) == axes
    for axis, motor in stage.axes.items():
        assert motor.user_readback.source == f"ca://{PREFIX}{axis.upper()}}}Mtr.RBV"
        assert motor.name == f"stage-{axis}"


@pytest.mark.parametrize(
    "stage_cls, pv_axes",
    [
        (XYThetaStage, {"x": "X", "y": "Y", "theta": "Th"}),
        (XYZThetaStage, {"x": "X", "y": "Y", "z": "Z", "theta": "Th"}),
        (XYPitchRollYawStage, {"x": "X", "y": "Y", "pitch": "P", "roll": "R", "yaw": "Yaw"}),
        (
            XYZPitchRollYawStage,
            {"x": "X", "y": "Y", "z": "Z", "pitch": "P", "roll": "R", "yaw": "Yaw"},
        ),
    ],
)
def test_rotation_stage_default_pv_axes(stage_cls: type[MotorizedStage], pv_axes: dict[str, str]):
    stage = stage_cls(PREFIX)
    assert {axis: motor.user_setpoint.source for axis, motor in stage.axes.items()} == {
        axis: f"ca://{PREFIX}{pv_axis}}}Mtr.VAL" for axis, pv_axis in pv_axes.items()
    }


def test_axis_suffixes_override_axis_suffix_annotation():
    class RotStage(MotorizedStage):
        phi: Annotated[Motor, AxisSuffix("Ph")]

    assert RotStage(PREFIX).phi.user_setpoint.source == f"ca://{PREFIX}Ph}}Mtr.VAL"
    stage = RotStage(PREFIX, axis_suffixes={"phi": "PhiA"})
    assert stage.phi.user_setpoint.source == f"ca://{PREFIX}PhiA}}Mtr.VAL"


@pytest.mark.parametrize("prefix", ["XF:17IDB-OP:AMX", "XF:17IDB-OP:AMX{Mir", "XF:17IDB-OP:AMX{Mir:"])
def test_kb_mirror_default_pvs(prefix: str):
    kb = KBMirror(prefix, name="kb")
    assert tuple(kb.horizontal.axes) == tuple(kb.vertical.axes) == ("x", "y", "pitch")
    assert kb.horizontal.pitch.user_setpoint.source == "ca://XF:17IDB-OP:AMX{Mir:KBH-Ax:P}Mtr.VAL"
    assert kb.vertical.y.user_setpoint.source == "ca://XF:17IDB-OP:AMX{Mir:KBV-Ax:Y}Mtr.VAL"
    assert kb.vertical.x.name == "kb-vertical-x"


def test_kb_mirror_custom_layout():
    class LegStage(MotorizedStage):
        upstream: Annotated[Motor, AxisSuffix("YU")]
        downstream: Annotated[Motor, AxisSuffix("YD")]

    kb = KBMirror(
        "XF:16IDA-OP",
        vertical_cls=LegStage,
        horizontal_id="KBH2",
        horizontal_kwargs={"axis_suffixes": {"x": "XU"}},
    )
    assert isinstance(kb.vertical, LegStage)
    assert kb.vertical.downstream.user_setpoint.source == "ca://XF:16IDA-OP{Mir:KBV-Ax:YD}Mtr.VAL"
    assert kb.horizontal.x.user_setpoint.source == "ca://XF:16IDA-OP{Mir:KBH2-Ax:XU}Mtr.VAL"


@pytest.mark.parametrize("prefix", ["XF:31ID1-ES{Stg:1", "XF:31ID1-ES{Stg:1-Ax:"])
def test_prefix_with_or_without_ax(prefix: str):
    stage = XYStage(prefix)
    assert stage.x.user_setpoint.source == "ca://XF:31ID1-ES{Stg:1-Ax:X}Mtr.VAL"


def test_append_ax_disabled():
    stage = XYStage("XF:31ID1-ES{Stg:1-", append_ax=False)
    assert stage.x.user_setpoint.source == "ca://XF:31ID1-ES{Stg:1-X}Mtr.VAL"


def test_axis_suffix_overrides():
    stage = XYStage("XF:TEST{Stg:2-Ax:", axis_suffixes={"x": "X1"}, motor_suffix="}Mtr2")
    assert stage.x.user_setpoint.source == "ca://XF:TEST{Stg:2-Ax:X1}Mtr2.VAL"
    assert stage.y.user_setpoint.source == "ca://XF:TEST{Stg:2-Ax:Y}Mtr2.VAL"
    with pytest.raises(ValueError, match="Unknown axes"):
        XYStage(PREFIX, axis_suffixes={"z": "Z"})


def test_axes_inferred_from_motor_annotations():
    class SampleStage(MotorizedStage):
        x: Motor
        theta: Motor
        label: str

    stage = SampleStage(PREFIX, axis_suffixes={"theta": "Th"})
    assert tuple(stage.axes) == ("x", "theta")
    assert stage.x.user_setpoint.source == f"ca://{PREFIX}X}}Mtr.VAL"
    assert stage.theta.user_setpoint.source == f"ca://{PREFIX}Th}}Mtr.VAL"


def test_custom_motor_annotation_is_instantiated():
    class CustomMotor(Motor):
        def __init__(self, prefix: str, name: str = "", *, gear_ratio: float = 1.0):
            self.gear_ratio = gear_ratio
            super().__init__(prefix, name=name)

    class CustomStage(XYStage):
        z: CustomMotor

    stage = CustomStage(PREFIX, axis_kwargs={"z": {"gear_ratio": 2.5}})
    assert type(stage.x) is Motor
    assert type(stage.z) is CustomMotor
    assert stage.z.gear_ratio == 2.5
    assert stage.z.user_setpoint.source == f"ca://{PREFIX}Z}}Mtr.VAL"
    with pytest.raises(ValueError, match="Unknown axes"):
        CustomStage(PREFIX, axis_kwargs={"q": {}})


def test_axis_kwargs_via_annotated():
    class CustomMotor(Motor):
        def __init__(self, prefix: str, name: str = "", *, gear_ratio: float = 1.0):
            self.gear_ratio = gear_ratio
            super().__init__(prefix, name=name)

    class CustomStage(MotorizedStage):
        y: Annotated[CustomMotor, {"gear_ratio": 3.0}]
        z: Annotated[CustomMotor, {"gear_ratio": 4.0}]

    stage = CustomStage(PREFIX, axis_kwargs={"z": {"gear_ratio": 5.0}})
    assert tuple(stage.axes) == ("y", "z")
    assert type(stage.y) is CustomMotor
    assert stage.y.gear_ratio == 3.0
    assert stage.z.gear_ratio == 5.0


@pytest.mark.asyncio
async def test_locate():
    async with init_devices(mock=True):
        stage = XYZStage(PREFIX)
    await stage.set((1.0, 2.0, 3.0))
    location = await stage.locate()
    assert location == {"setpoint": (1.0, 2.0, 3.0), "readback": (1.0, 2.0, 3.0)}


@pytest.mark.asyncio
async def test_set_moves_axes():
    async with init_devices(mock=True):
        stage = XYZStage(PREFIX)

    await stage.set((1.0, 2.0, 3.0))
    assert [await m.user_readback.get_value() for m in stage.axes.values()] == [1.0, 2.0, 3.0]

    await stage.set((None, 5.0, None))
    await stage.set({"z": -1.0})
    assert [await m.user_readback.get_value() for m in stage.axes.values()] == [1.0, 5.0, -1.0]

    with pytest.raises(ValueError, match="expects 3 positions"):
        await stage.set((1.0, 2.0))
    with pytest.raises(ValueError, match="Unknown axes"):
        await stage.set({"q": 1.0})


def test_stage_in_plans(RE):
    with init_devices(mock=True):
        stage = XYStage(PREFIX)

    docs = []
    RE(bps.mv(stage, (1.5, -2.5)))
    RE(bps.mv(stage.x, 4.0))

    def read_plan():
        yield from bps.open_run()
        yield from bps.trigger_and_read([stage])
        yield from bps.close_run()

    RE(read_plan(), lambda name, doc: docs.append((name, doc)))
    event = next(doc for name, doc in docs if name == "event")
    assert event["data"]["stage-x"] == 4.0
    assert event["data"]["stage-y"] == -2.5


class _FilterPosition(float, Enum):
    OUT = 0.0
    AL_100UM = 12.5
    CU_50UM = 25.0


class _OtherPosition(float, Enum):
    OUT = 0.0


def _filter_wheel() -> EnumPositionMotor[_FilterPosition]:
    with init_devices(mock=True):
        wheel = EnumPositionMotor("XF:31ID1-OP{Fltr:1-Ax:X}Mtr", _FilterPosition, name="wheel")
    return wheel


@pytest.mark.parametrize(
    "value, position",
    [
        (_FilterPosition.CU_50UM, 25.0),
        (12.5, 12.5),
        (25, 25.0),  # an int matching a position
        (12.5 + 1e-12, 12.5),  # float round-off
        ("cu_50um", 25.0),
        ("Al_100um", 12.5),
        ("OUT", 0.0),
    ],
)
def test_enum_position_motor_moves_to_a_position(RE, value, position):
    wheel = _filter_wheel()
    set_mock_value(wheel.motor.user_readback, 99.0)

    RE(bps.mv(wheel, value))

    assert call_in_bluesky_event_loop(wheel.motor.user_readback.get_value()) == position


@pytest.mark.parametrize("value", [5.0, "copper", True, _OtherPosition.OUT, None, [12.5]])
@pytest.mark.asyncio
async def test_enum_position_motor_rejects_other_values(RE, value):
    wheel = _filter_wheel()
    with pytest.raises(ValueError, match="AL_100UM \\(12.5\\)"):
        await wheel.set(value)


@pytest.mark.asyncio
async def test_enum_position_motor_forwards_progress_and_reads_its_position(RE):
    wheel = _filter_wheel()
    updates: list[dict] = []

    status = wheel.set(_FilterPosition.AL_100UM)
    status.watch(lambda **kwargs: updates.append(kwargs))
    await status

    assert updates[-1]["target"] == 12.5
    assert set(await wheel.read()) == {"wheel-position"}


def test_enum_position_motor_needs_numeric_positions():
    class Named(Enum):
        IN = "in"

    class Empty(Enum):
        pass

    with pytest.raises(TypeError, match="IN not numbers"):
        EnumPositionMotor("XF:T{F:1-Ax:X}Mtr", Named)
    with pytest.raises(TypeError, match="non-empty"):
        EnumPositionMotor("XF:T{F:1-Ax:X}Mtr", Empty)



def test_enum_position_motor_matches_names_exactly_or_upper_cased(RE):
    GuiPosition = Enum("GuiPosition", {"Out": 0.0, "Cu 50 um": 25.0, "IN": 12.5}, type=float)
    with init_devices(mock=True):
        stage = EnumPositionMotor("XF:31ID1-OP{Fltr:1-Ax:X}Mtr", GuiPosition, name="stage")

    for value, position in [("Cu 50 um", 25.0), ("Out", 0.0), ("in", 12.5)]:
        RE(bps.mv(stage, value))
        assert call_in_bluesky_event_loop(stage.motor.user_readback.get_value()) == position

    async def set_stage(value):
        await stage.set(value)

    for value in ["cu 50 um", "out"]:  # neither as given nor upper-cased
        with pytest.raises(ValueError, match="Can't set stage"):
            call_in_bluesky_event_loop(set_stage(value))


@pytest.mark.parametrize(
    "readback, tolerance, position",
    [
        (25.0, None, "CU_50UM"),
        (25.005, None, "CU_50UM"),  # within the motor's 0.01 deadband
        (25.05, None, ""),  # between positions
        (25.05, 0.1, "CU_50UM"),  # an explicit tolerance overrides the deadband
        (0.0, None, "OUT"),
    ],
)
@pytest.mark.asyncio
async def test_enum_position_motor_reports_its_position(RE, readback, tolerance, position):
    with init_devices(mock=True):
        wheel = EnumPositionMotor(
            "XF:31ID1-OP{Fltr:1-Ax:X}Mtr", _FilterPosition, name="wheel", tolerance=tolerance
        )
    set_mock_value(wheel.motor.deadband, 0.01)
    set_mock_value(wheel.motor.user_readback, readback)

    assert await wheel.position.get_value() == position
    assert (await wheel.read())["wheel-position"]["value"] == position



@pytest.mark.asyncio
async def test_enum_position_motor_subscriptions_follow_its_position(RE):
    wheel = _filter_wheel()
    set_mock_value(wheel.motor.deadband, 0.01)
    received: list[dict] = []

    wheel.subscribe_reading(received.append)
    wheel.subscribe_reading(received.append)  # no second subscription
    set_mock_value(wheel.motor.user_readback, 25.0)
    assert received[-1]["wheel-position"]["value"] == "CU_50UM"
    count = len(received)

    wheel.clear_sub(received.append)
    set_mock_value(wheel.motor.user_readback, 0.0)
    assert len(received) == count


def test_enum_position_motor_monitor_events_match_their_descriptor(RE):
    wheel = _filter_wheel()
    set_mock_value(wheel.motor.deadband, 0.01)
    docs: list[tuple[str, dict]] = []

    def plan():
        yield from bps.open_run()
        yield from bps.monitor(wheel, name="wheel_position")
        yield from bps.mv(wheel, _FilterPosition.AL_100UM)
        yield from bps.unmonitor(wheel)
        yield from bps.close_run()

    RE(plan(), lambda name, doc: docs.append((name, doc)))

    (descriptor,) = [d for n, d in docs if n == "descriptor" and d["name"] == "wheel_position"]
    events = [d for n, d in docs if n == "event" and d["descriptor"] == descriptor["uid"]]
    assert events[-1]["data"] == {"wheel-position": "AL_100UM"}
    for event in events:
        assert set(event["data"]) == set(descriptor["data_keys"])
