import asyncio
from unittest.mock import call

import numpy as np
from bluesky import RunEngine
import bluesky.plans as bp
from bluesky_tiled_plugins import TiledWriter
import pytest
from ophyd_async.core import (
    DetectorTrigger,
    EnableDisable,
    StrictEnum,
    TriggerInfo,
    callback_on_mock_put,
    get_mock_put,
    set_mock_put_proceeds,
    set_mock_value,
    soft_signal_rw,
    wait_for_value,
)
from ophyd_async.epics.adcore import NDArrayBaseIO, NDPluginBaseIO
from tiled.client import from_uri
from tiled.server import SimpleTiledServer


from nslsii.ophyd_async.devices import (
    ContAcqQuadEM,
    NDTimeSeriesIO,
    NDTimeSeriesNIO,
    QUADEM_TIME_SERIES_CHANNELS,
    QuadEM,
    QuadEMAcquireLogic,
    QuadEMAcquireMode,
    QuadEMDriverIO,
    QuadEMStatsIO,
)
from nslsii.ophyd_async.devices.quadem import _select_internal_trigger_mode


def _quadem(name: str = "qem", **kwargs) -> QuadEM:
    return QuadEM(QuadEMDriverIO("TEST:QEM:"), "TEST:QEM:", name=name, **kwargs)


def _primary_stats(device: QuadEM) -> tuple[QuadEMStatsIO, ...]:
    return (
        *device.current.values(),
        device.sum_x,
        device.sum_y,
        device.sum_all,
        device.diff_x,
        device.diff_y,
        device.pos_x,
        device.pos_y,
    )


def _source_without_mock_prefix(signal) -> str:
    return signal.source.removeprefix("mock+")


async def _complete_trigger(device: QuadEM) -> None:
    acquisition_started = asyncio.Event()

    def record_acquire(value: bool) -> None:
        if value:
            acquisition_started.set()

    with callback_on_mock_put(device.driver.acquire, record_acquire):
        set_mock_put_proceeds(device.driver.acquire, False)
        try:
            status = device.trigger()
            await asyncio.wait_for(acquisition_started.wait(), timeout=1)
            await wait_for_value(device.driver.acquire, True, timeout=1)
            set_mock_value(device.driver.acquire, False)
            set_mock_put_proceeds(device.driver.acquire, True)
            await status
        finally:
            set_mock_put_proceeds(device.driver.acquire, True)


async def _assert_pending(status) -> None:
    done, _ = await asyncio.wait({status.task}, timeout=0.2)
    assert not done


async def _connect_cont_acq(all_channels_address: int = 11) -> ContAcqQuadEM:
    """Mock an IOC that acquires continuously with its capture path wired."""
    device = ContAcqQuadEM("TEST:EM:", all_channels_address=all_channels_address, name="em")
    await device.connect(mock=True)
    set_mock_value(device.driver.port_name, "EM")
    set_mock_value(device.driver.acquire, True)
    set_mock_value(device.driver.acquire_mode, QuadEMAcquireMode.CONTINUOUS)
    set_mock_value(device.driver.averaging_time, 0.1)
    set_mock_value(device.cb.nd_array_port, "EM")
    set_mock_value(device.cb.nd_array_address, all_channels_address)
    set_mock_value(device.cb.port_name, "EM_CB1")
    set_mock_value(device.cb_stats.nd_array_port, "EM_CB1")
    return device


@pytest.mark.asyncio
async def test_quadem_topology_reuses_adcore_plugins() -> None:
    device = _quadem()
    await device.connect(mock=True)

    assert isinstance(device.driver, QuadEMDriverIO)
    assert isinstance(device.current[1], QuadEMStatsIO)
    assert (
        _source_without_mock_prefix(device.current[1].enable_callbacks)
        == "ca://TEST:QEM:Current1:EnableCallbacks_RBV"
    )
    assert _source_without_mock_prefix(device.current[1].mean_value) == "ca://TEST:QEM:Current1:MeanValue_RBV"
    assert _source_without_mock_prefix(device.current[1].sigma) == "ca://TEST:QEM:Current1:Sigma_RBV"


@pytest.mark.asyncio
async def test_quadem_reads_scalar_statistics_from_standard_detector() -> None:
    device = _quadem()
    await device.connect(mock=True)
    stats = _primary_stats(device)
    expected_values = {stats_plugin.mean_value.name: float(index) for index, stats_plugin in enumerate(stats)}
    for stats_plugin, value in zip(stats, expected_values.values(), strict=True):
        set_mock_value(stats_plugin.mean_value, value)
    set_mock_value(device.driver.fast_current_averages[1], -1.0)

    await device.stage()
    await _complete_trigger(device)

    readings = await device.read()
    assert {name: reading["value"] for name, reading in readings.items()} == expected_values
    assert device.hints["fields"] == [device.current[index].mean_value.name for index in range(1, 5)]
    assert await device.driver.fast_current_averages[1].get_value() == -1.0
    assert device.driver.fast_current_averages[1].name not in readings

    configuration = await device.read_configuration()
    assert {
        device.driver.acquire_mode.name,
        device.driver.integration_time.name,
        device.driver.averaging_time.name,
        device.driver.fast_averaging_time.name,
        device.driver.values_per_read.name,
        device.driver.num_acquire.name,
    } <= configuration.keys()


@pytest.mark.asyncio
async def test_quadem_preparation_and_lifecycle() -> None:
    device = _quadem()
    await device.connect(mock=True)
    stats = _primary_stats(device)
    for stats_plugin in stats:
        set_mock_value(stats_plugin.compute_statistics, False)

    set_mock_value(device.driver.acquire, True)
    await device.stage()
    assert await device.driver.acquire.get_value() is False

    await device.prepare(TriggerInfo(livetime=0.02))
    assert await device.driver.averaging_time.get_value() == 0.02
    assert await device.driver.acquire_mode.get_value() == QuadEMAcquireMode.SINGLE
    assert await device.driver.num_acquire.get_value() == 1
    assert await device.driver.wait_for_plugins.get_value() is True
    for stats_plugin in stats:
        assert await stats_plugin.enable_callbacks.get_value() == EnableDisable.ENABLE
        assert get_mock_put(stats_plugin.enable_callbacks).await_args_list == [call(EnableDisable.ENABLE)]
        assert await stats_plugin.compute_statistics.get_value() is True
        assert get_mock_put(stats_plugin.compute_statistics).await_args_list == [call(True)]

    with pytest.raises(ValueError, match="nonzero deadtime"):
        await device.prepare(TriggerInfo(deadtime=0.01))
    with pytest.raises(ValueError, match="one exposure"):
        await device.prepare(TriggerInfo(number_of_events=2))
    for trigger in (DetectorTrigger.EXTERNAL_EDGE, DetectorTrigger.EXTERNAL_LEVEL):
        with pytest.raises(ValueError, match="not supported"):
            await device.prepare(TriggerInfo(trigger=trigger))

    await device.unstage()
    assert await device.driver.acquire.get_value() is False


@pytest.mark.asyncio
async def test_quadem_trigger_waits_for_acquire_to_clear() -> None:
    device = _quadem()
    await device.connect(mock=True)
    await device.stage()

    acquisition_started = asyncio.Event()

    def record_acquire(value: bool) -> None:
        if value:
            acquisition_started.set()

    with callback_on_mock_put(device.driver.acquire, record_acquire):
        set_mock_put_proceeds(device.driver.acquire, False)
        try:
            status = device.trigger()
            await asyncio.wait_for(acquisition_started.wait(), timeout=1)
            await wait_for_value(device.driver.acquire, True, timeout=1)
            assert not status.done

            set_mock_value(device.driver.acquire, False)
            set_mock_put_proceeds(device.driver.acquire, True)
            await status
            assert status.success
        finally:
            set_mock_put_proceeds(device.driver.acquire, True)


@pytest.mark.asyncio
async def test_quadem_trigger_fails_when_acquisition_never_finishes(monkeypatch) -> None:
    monkeypatch.setattr("nslsii.ophyd_async.devices.quadem.DEFAULT_TIMEOUT", 0.1)
    device = _quadem()
    await device.connect(mock=True)
    set_mock_value(device.driver.averaging_time, 0.05)
    await device.stage()

    set_mock_put_proceeds(device.driver.acquire, False)
    try:
        status = device.trigger()
        done, _ = await asyncio.wait({status.task}, timeout=2)
        assert done
        assert isinstance(status.exception(), TimeoutError)
    finally:
        set_mock_put_proceeds(device.driver.acquire, True)


@pytest.mark.asyncio
async def test_quadem_attaches_time_series_plugin() -> None:
    device = _quadem()
    time_series = NDTimeSeriesIO("TEST:QEM:TS:", channels=QUADEM_TIME_SERIES_CHANNELS)
    with_time_series = _quadem("qem_ts", plugins={"time_series": time_series})
    await device.connect(mock=True)
    await with_time_series.connect(mock=True)

    assert not hasattr(device, "time_series")
    assert with_time_series.time_series is time_series
    assert isinstance(time_series, NDPluginBaseIO)
    assert isinstance(time_series, NDArrayBaseIO)
    assert set(time_series.channels) == set(QUADEM_TIME_SERIES_CHANNELS)
    assert isinstance(time_series.channels["current_1"], NDTimeSeriesNIO)
    assert _source_without_mock_prefix(time_series.enable_callbacks) == "ca://TEST:QEM:TS:EnableCallbacks_RBV"
    assert (
        _source_without_mock_prefix(time_series.channels["current_1"].time_series)
        == "ca://TEST:QEM:TS:Current1:TimeSeries"
    )
    assert (
        _source_without_mock_prefix(time_series.channels["sum_all"].time_series)
        == "ca://TEST:QEM:TS:SumAll:TimeSeries"
    )


@pytest.mark.asyncio
async def test_quadem_calibration_controls_are_opt_in() -> None:
    device = _quadem()
    with_calibration = QuadEM(
        QuadEMDriverIO("TEST:QEM:", with_calibration_controls=True), "TEST:QEM:", name="qem_calibration"
    )
    await device.connect(mock=True)
    await with_calibration.connect(mock=True)

    assert not hasattr(device.driver, "calibration_mode")
    assert not hasattr(device.driver, "adc_offsets")
    assert not hasattr(device.driver, "copy_adc_offsets")
    assert (
        _source_without_mock_prefix(with_calibration.driver.calibration_mode)
        == "ca://TEST:QEM:CalibrationMode_RBV"
    )
    assert _source_without_mock_prefix(with_calibration.driver.adc_offsets[4]) == "ca://TEST:QEM:ADCOffset4"
    assert hasattr(with_calibration.driver, "copy_adc_offsets")


def test_quadem_writes_scalar_statistics_to_tiled() -> None:
    device = _quadem()
    asyncio.run(device.connect(mock=True))
    stats = _primary_stats(device)
    for expected, stats_plugin in enumerate(stats, start=1):
        set_mock_value(stats_plugin.mean_value, float(expected))

    def clear_after_start(value: bool) -> None:
        if value:
            asyncio.get_running_loop().call_soon(set_mock_value, device.driver.acquire, False)

    with SimpleTiledServer() as server:
        client = from_uri(server.uri)
        writer = TiledWriter(client)
        run_engine = RunEngine()
        with callback_on_mock_put(device.driver.acquire, clear_after_start):
            run_engine(bp.count([device]), writer)

        primary = client.values().last()["primary"]
        for expected, stats_plugin in enumerate(stats, start=1):
            assert primary[stats_plugin.mean_value.name].read().item() == float(expected)


class _TriggerMenu(StrictEnum):
    FREE_RUN = "Free run"
    EXT_BULB = "Ext. bulb"


@pytest.mark.asyncio
async def test_internal_trigger_mode_is_the_first_menu_choice() -> None:
    trigger_mode = soft_signal_rw(_TriggerMenu, _TriggerMenu.EXT_BULB, name="trigger_mode")

    await _select_internal_trigger_mode(trigger_mode)

    assert await trigger_mode.get_value() == _TriggerMenu.FREE_RUN


def test_quadem_takes_its_logics_all_together_or_not_at_all() -> None:
    driver = QuadEMDriverIO("TEST:QEM:")
    with pytest.raises(ValueError, match="together"):
        QuadEM(driver, "TEST:QEM:", acquire_logic=QuadEMAcquireLogic(driver), name="qem")


@pytest.mark.asyncio
async def test_cont_acq_requires_continuous_acquisition_and_matching_averaging_time() -> None:
    device = await _connect_cont_acq()

    set_mock_value(device.driver.acquire, False)
    with pytest.raises(RuntimeError, match="Continuous"):
        await device.prepare(TriggerInfo())
    set_mock_value(device.driver.acquire, True)
    set_mock_value(device.driver.acquire_mode, QuadEMAcquireMode.SINGLE)
    with pytest.raises(RuntimeError, match="Continuous"):
        await device.prepare(TriggerInfo())
    set_mock_value(device.driver.acquire_mode, QuadEMAcquireMode.CONTINUOUS)
    with pytest.raises(ValueError, match="averaging time"):
        await device.prepare(TriggerInfo(livetime=0.2))


@pytest.mark.asyncio
async def test_cont_acq_configures_the_capture_path_without_touching_acquisition() -> None:
    device = await _connect_cont_acq()

    await device.stage()
    assert await device.cb.capture.get_value() is True
    assert await device.cb.pre_count.get_value() == 0
    await device.prepare(TriggerInfo(livetime=0.1))
    assert await device.cb.post_count.get_value() == 1
    assert await device.cb_stats.enable_callbacks.get_value() == EnableDisable.ENABLE
    assert await device.cb_stats.compute_centroid.get_value() is True
    assert await device.cb_stats.compute_profiles.get_value() is True
    await device.unstage()

    assert await device.cb.capture.get_value() is False
    assert await device.driver.acquire.get_value() is True
    for signal in (device.driver.acquire, device.driver.acquire_mode, device.driver.averaging_time):
        assert get_mock_put(signal).call_args_list == []


@pytest.mark.asyncio
@pytest.mark.parametrize(("all_channels_address", "other_address"), [(11, 14), (14, 11)])
async def test_cont_acq_stage_rejects_a_capture_path_off_the_all_channels_block(
    all_channels_address: int, other_address: int
) -> None:
    device = await _connect_cont_acq(all_channels_address)
    set_mock_value(device.cb.nd_array_address, other_address)
    with pytest.raises(RuntimeError, match="all-channels block"):
        await device.stage()

    set_mock_value(device.cb.nd_array_address, all_channels_address)
    set_mock_value(device.cb_stats.nd_array_port, "EM")
    with pytest.raises(RuntimeError, match="circular buffer"):
        await device.stage()


@pytest.mark.asyncio
async def test_cont_acq_trigger_reads_the_first_complete_block_after_it() -> None:
    device = await _connect_cont_acq(all_channels_address=14)
    set_mock_value(device.cb.array_counter, 10)
    set_mock_value(device.cb_stats.array_counter, 3)
    await device.stage()
    gate_opened = asyncio.Event()

    with callback_on_mock_put(device.cb.trigger_, lambda value: gate_opened.set()):
        status = device.trigger()
        # The block in progress started before the trigger, so the gate stays shut.
        await _assert_pending(status)
        assert not gate_opened.is_set()

        set_mock_value(device.cb.array_counter, 11)
        await asyncio.wait_for(gate_opened.wait(), timeout=1)
    await _assert_pending(status)

    # The circular buffer has passed the next block on, but the statistics plugin
    # has not processed it yet.
    set_mock_value(device.cb.trigger_, False)
    await _assert_pending(status)

    block_means = np.arange(14, dtype=np.float64) * 1.5
    set_mock_value(device.cb_stats.profile_average_x, block_means)
    set_mock_value(device.cb_stats.array_counter, 4)
    await asyncio.wait_for(status, timeout=1)

    readings = await device.read()
    assert {name: reading["value"] for name, reading in readings.items()} == {
        f"em-{channel}": block_means[index] for index, channel in enumerate(QUADEM_TIME_SERIES_CHANNELS)
    }
    assert device.hints["fields"] == [f"em-current_{index}" for index in range(1, 5)]
