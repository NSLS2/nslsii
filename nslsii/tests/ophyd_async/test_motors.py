from typing import Annotated

import bluesky.plan_stubs as bps
import pytest
from bluesky.run_engine import call_in_bluesky_event_loop
from ophyd_async.core import init_devices, set_mock_value
from ophyd_async.epics.motor import Motor

from nslsii.ophyd_async.devices import (
    AxisSuffix,
    Encoder,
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


class EncodedXYStage(XYStage):
    x_enc: Annotated[Encoder, AxisSuffix("Xe")]
    y_enc: Encoder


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


def test_encoder_axes_follow_pv_convention_but_are_not_stage_axes():
    stage = EncodedXYStage(PREFIX, name="stage", axis_suffixes={"y_enc": "Ye"})
    assert tuple(stage.axes) == ("x", "y")
    assert stage.encoders == {"x_enc": stage.x_enc, "y_enc": stage.y_enc}
    assert stage.x_enc.user_readback.source == f"ca://{PREFIX}Xe}}Mtr.RBV"
    assert stage.y_enc.user_readback.source == f"ca://{PREFIX}Ye}}Mtr.RBV"
    assert EncodedXYStage(PREFIX).y_enc.user_readback.source == f"ca://{PREFIX}Y_ENC}}Mtr.RBV"


@pytest.mark.asyncio
async def test_set_rejects_encoder_axes():
    async with init_devices(mock=True):
        stage = EncodedXYStage(PREFIX)

    with pytest.raises(ValueError, match="Unknown axes"):
        await stage.set({"x_enc": 1.0})
    with pytest.raises(ValueError, match="expects 2 positions"):
        await stage.set((1.0, 2.0, 3.0))


def test_encoders_in_plans(RE):
    with init_devices(mock=True):
        stage = EncodedXYStage(PREFIX)
    set_mock_value(stage.x_enc.user_readback, 0.125)
    set_mock_value(stage.x_enc.motor_egu, "mrad")

    docs = []

    def read_plan():
        yield from bps.open_run()
        yield from bps.trigger_and_read([stage])
        yield from bps.close_run()

    RE(read_plan(), lambda name, doc: docs.append((name, doc)))
    descriptor = next(doc for name, doc in docs if name == "descriptor")
    event = next(doc for name, doc in docs if name == "event")
    assert event["data"]["stage-x_enc"] == 0.125
    assert descriptor["configuration"]["stage"]["data"]["stage-x_enc-motor_egu"] == "mrad"
    assert {"stage-x_enc", "stage-y_enc"} <= set(stage.hints["fields"])
