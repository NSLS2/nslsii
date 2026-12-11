import bluesky.plan_stubs as bps
import pytest
from bluesky.run_engine import RunEngine, call_in_bluesky_event_loop
from bluesky.utils import FailedStatus
from ophyd_async.core import callback_on_mock_put, get_mock_put, init_devices, set_mock_value

from nslsii.ophyd_async.devices import (
    APCOutletState,
    APCPDU,
    APCPDUModel,
    CaparocCircuitBreaker,
)
from nslsii.ophyd_async.devices.power_distribution import _APC_PDU_MODELS

PDU = "XF:31ID1-ES{PDU:1}"
CB = "XF:31ID1-ES{CAPAROC:1}"


def test_every_apc_pdu_model_has_a_layout():
    assert set(_APC_PDU_MODELS) == set(APCPDUModel)


@pytest.mark.parametrize(
    "model, outlets, voltage_pv, has_power_factor",
    [
        ("AP7900", 8, "E-RB", True),
        ("AP7930", 24, "E-RB", True),
        (APCPDUModel.AP8959, 24, "E-I", False),
    ],
)
def test_apc_pdu_pvs(model, outlets, voltage_pv, has_power_factor):
    pdu = APCPDU(PDU, model, name="pdu")

    assert len(pdu.outlets) == outlets
    assert pdu.voltage.source == f"ca://{PDU}{voltage_pv}"
    assert hasattr(pdu, "power_factor") is has_power_factor
    assert pdu.current.source == f"ca://{PDU}I-I"
    assert pdu.max_current.source == f"ca://{PDU}I:Max-RB"
    assert pdu.all_outlets.source == f"ca://{PDU}Sw:All-Sel"
    outlet = pdu.outlets[outlets]
    assert outlet.state.source == f"ca://{PDU}Sw:{outlets}-Sts"
    assert outlet.command.source == f"ca://{PDU}Sw:{outlets}-Sel"
    assert outlet.label.source == f"ca://{PDU}Sw:Name{outlets}-RB"
    assert outlet.on_delay.source == f"ca://{PDU}Sw:OnTime{outlets}-Sts"


def test_apc_pdu_rejects_unknown_models():
    with pytest.raises(ValueError, match="Unsupported APC PDU model"):
        APCPDU(PDU, "AP9999")


def _pdu() -> APCPDU:
    with init_devices(mock=True):
        pdu = APCPDU(PDU, "AP7900")
    for outlet in pdu.outlets.values():
        # The PDU reports the new state on its next poll
        callback_on_mock_put(
            outlet.command,
            lambda value, outlet=outlet, **_: set_mock_value(outlet.state, value)
            if value in (APCOutletState.ON, APCOutletState.OFF)
            else None,
        )
    return pdu


@pytest.mark.parametrize("value, state", [(True, "On"), (False, "Off"), (APCOutletState.ON, "On")])
def test_apc_outlet_switches_and_waits_for_its_state(RE: RunEngine, value, state):
    pdu = _pdu()
    outlet = pdu.outlets[3]

    RE(bps.mv(outlet, value))

    get_mock_put(outlet.command).assert_called_once_with(APCOutletState(state))
    assert call_in_bluesky_event_loop(outlet.state.get_value()) == APCOutletState(state)


def test_apc_outlet_other_commands_dont_wait(RE: RunEngine, monkeypatch):
    monkeypatch.setattr("nslsii.ophyd_async.devices.power_distribution.DEFAULT_TIMEOUT", 0.1)
    pdu = _pdu()
    outlet = pdu.outlets[3]

    RE(bps.mv(outlet, APCOutletState.REBOOT))  # state stays Off: would time out if waited

    get_mock_put(outlet.command).assert_called_once_with(APCOutletState.REBOOT)


@pytest.mark.parametrize("value", ["On", 1, None])
def test_apc_outlet_rejects_other_values(RE: RunEngine, value):
    pdu = _pdu()
    with pytest.raises(FailedStatus, match="expected True/False or an APCOutletState"):
        RE(bps.mv(pdu.outlets[1], value))


def test_caparoc_pvs():
    cb = CaparocCircuitBreaker(CB, name="cb")

    assert len(cb.channels) == 13
    assert len(cb.modules) == 4
    assert cb.total_current.source == f"ca://{CB}I:Total-I"
    assert cb.input_voltage.source == f"ca://{CB}E:Total-I"
    assert cb.global_status.source == f"ca://{CB}Sts:Glb-Sts"
    assert cb.product_name.source == f"ca://{CB}Name:Mod0-I"
    channel = cb.channels[13]
    assert channel.is_on.source == f"ca://{CB}Sts:CtrlCh13-Sts"
    assert channel.load_current.source == f"ca://{CB}I:LoadCh13-I"
    assert channel.nominal_current.source == f"ca://{CB}I:NomCh13-RB"
    assert channel.error_count.source == f"ca://{CB}Cnt:ErrCh13-I"
    module = cb.modules[4]
    assert module.channel_count.source == f"ca://{CB}Cnt:ChMod4-I"
    assert module.product_name.source == f"ca://{CB}Name:Mod4-I"


def _cb() -> CaparocCircuitBreaker:
    with init_devices(mock=True):
        cb = CaparocCircuitBreaker(CB)
    return cb


@pytest.mark.parametrize("value", [True, False])
def test_caparoc_channel_switches(RE: RunEngine, value):
    cb = _cb()
    channel = cb.channels[5]
    set_mock_value(channel.is_on, not value)

    RE(bps.mv(channel, value))

    get_mock_put(channel.is_on).assert_called_once_with(value)


@pytest.mark.asyncio
async def test_caparoc_readings(RE: RunEngine):
    cb = _cb()
    set_mock_value(cb.channels[2].load_current, 1.25)
    set_mock_value(cb.channels[2].is_on, True)

    reading = await cb.read()

    assert reading["cb-channels-2-load_current"]["value"] == 1.25
    assert reading["cb-channels-2-is_on"]["value"] is True
    config = await cb.read_configuration()
    assert "cb-channels-2-nominal_current" in config
    assert "cb-module_count" in config
