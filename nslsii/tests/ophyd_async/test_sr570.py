import pytest
from ophyd_async.core import get_mock_put, init_devices

from nslsii.ophyd_async.devices import (
    SR570,
    SR570FilterType,
    SR570SensitivityNumber,
    SR570SensitivityUnit,
)

PREFIX = "XF:07ID-ES{SR570:01}"


@pytest.mark.asyncio
async def test_pvs_are_addressed():
    async with init_devices(mock=True):
        sr570 = SR570(PREFIX, name="sr570")
    assert sr570.sensitivity_num.source == f"mock+ca://{PREFIX}sens_num"
    assert sr570.offset_uncal.source == f"mock+ca://{PREFIX}off_u_put"
    assert sr570.bias.source == f"mock+ca://{PREFIX}bias_put"
    assert sr570.lowpass_freq.source == f"mock+ca://{PREFIX}low_freq"


@pytest.mark.asyncio
async def test_settings_are_configuration():
    async with init_devices(mock=True):
        sr570 = SR570(PREFIX, name="sr570")
    assert await sr570.read() == {}
    config = await sr570.read_configuration()
    assert "sr570-sensitivity_num" in config
    assert "sr570-filter_type" in config
    assert "sr570-init" not in config


@pytest.mark.asyncio
async def test_set_sensitivity_and_filter():
    async with init_devices(mock=True):
        sr570 = SR570(PREFIX, name="sr570")
    await sr570.sensitivity_num.set(SR570SensitivityNumber.S_200)
    await sr570.sensitivity_unit.set(SR570SensitivityUnit.NA_PER_V)
    await sr570.filter_type.set(SR570FilterType.LOWPASS_12DB)
    get_mock_put(sr570.sensitivity_num).assert_called_once_with("200")
    get_mock_put(sr570.sensitivity_unit).assert_called_once_with("nA/V")
    get_mock_put(sr570.filter_type).assert_called_once_with("12 dB lowpass")
