"""Ophyd-async components for quadEM IOCs.

``QuadEM`` reads scalar statistics from the standard ADCore plugins loaded by a
quadEM IOC, one internal acquisition per trigger, unless it is given other
trigger, acquire, and data logic. ``ContAcqQuadEM`` reads the same means from
one gated block per trigger while acquisition keeps running.
"""

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Annotated as A

import numpy as np
from event_model import DataKey
from ophyd_async.core import (
    DEFAULT_TIMEOUT,
    Array1D,
    AsyncStatus,
    DetectorAcquireLogic,
    DetectorDataLogic,
    DetectorTriggerLogic,
    DeviceVector,
    EnableDisable,
    ReadableDataProvider,
    SignalR,
    SignalRW,
    StandardDetector,
    StrictEnum,
    SupersetEnum,
    TriggerInfo,
    merge_gathered_dicts,
    non_zero,
    set_and_wait_for_value,
    wait_for_value,
)
from ophyd_async.epics.adcore import (
    NDArrayBaseIO,
    NDCBFlushOnSoftTrgMode,
    NDCircularBuffIO,
    NDPluginBaseIO,
    NDStatsIO,
)
from ophyd_async.epics.core import (
    EpicsOptions,
    PvSuffix,
    epics_signal_r,
    epics_signal_rw,
    epics_triggerable_command,
    stop_busy_record,
)

__all__ = [
    "QuadEMAcquireMode",
    "QuadEMGeometry",
    "QuadEMDriverIO",
    "QuadEMStatsIO",
    "QUADEM_TIME_SERIES_CHANNELS",
    "QuadEMInternalTriggerLogic",
    "QuadEMAcquireLogic",
    "QuadEMStatisticsDataLogic",
    "QuadEM",
    "QuadEMBlockStatsIO",
    "QuadEMContAcqTriggerLogic",
    "QuadEMContAcqAcquireLogic",
    "QuadEMBlockMeansDataLogic",
    "ContAcqQuadEM",
]

QUADEM_TIME_SERIES_CHANNELS: Mapping[str, str] = {
    "current_1": "Current1:",
    "current_2": "Current2:",
    "current_3": "Current3:",
    "current_4": "Current4:",
    "sum_x": "SumX:",
    "sum_y": "SumY:",
    "sum_all": "SumAll:",
    "diff_x": "DiffX:",
    "diff_y": "DiffY:",
    "pos_x": "PosX:",
    "pos_y": "PosY:",
}


class QuadEMAcquireMode(StrictEnum):
    """Stable acquisition mode values exposed by quadEM controllers.

    Attributes
    ----------
    CONTINUOUS : str
        Acquire continuously.
    MULTIPLE : str
        Acquire a configured number of samples.
    SINGLE : str
        Acquire one sample.
    """

    CONTINUOUS = "Continuous"
    MULTIPLE = "Multiple"
    SINGLE = "Single"


class QuadEMGeometry(SupersetEnum):
    """Position-geometry values exposed by quadEM controllers.

    IOCs may expose only some of these values: quadEM releases before R9-6
    offer only ``Diamond`` and ``Square``, before R9-7 no ``Custom``, and the
    NSLS-II electrometer IOC has no ``Custom`` and computes ``Diamond``
    positions for ``SquareCC``.

    Attributes
    ----------
    DIAMOND : str
        Diamond geometry.
    SQUARE : str
        Square geometry.
    SQUARE_CC : str
        Corner-corrected square geometry.
    CUSTOM : str
        User-defined geometry.
    """

    DIAMOND = "Diamond"
    SQUARE = "Square"
    SQUARE_CC = "SquareCC"
    CUSTOM = "Custom"


class QuadEMDriverIO(NDArrayBaseIO):
    """EPICS IO map for a standard quadEM driver.

    Parameters
    ----------
    prefix : str
        PV prefix of the quadEM controller.
    name : str, optional
        Ophyd device name.
    with_calibration_controls : bool, optional
        Attach ``CalibrationMode``, ``ADCOffset1`` through ``ADCOffset4``,
        and ``CopyADCOffsets.PROC``. Enable this only for IOCs that expose
        those model-specific records.

    Notes
    -----
    The map inherits the NDArray driver records from ``NDArrayBaseIO``. The
    generic acquisition lifecycle never changes calibration, bias, offset, or
    scale controls.
    """

    acquire: A[SignalRW[bool], PvSuffix("Acquire"), EpicsOptions(wait=non_zero)]
    wait_for_plugins: A[SignalRW[bool], PvSuffix("WaitForPlugins")]
    acquire_mode: A[SignalRW[QuadEMAcquireMode], PvSuffix.rbv("AcquireMode")]
    integration_time: A[SignalRW[float], PvSuffix.rbv("IntegrationTime")]
    averaging_time: A[SignalRW[float], PvSuffix.rbv("AveragingTime")]
    fast_averaging_time: A[SignalRW[float], PvSuffix.rbv("FastAveragingTime")]
    values_per_read: A[SignalRW[int], PvSuffix.rbv("ValuesPerRead")]
    num_acquire: A[SignalRW[int], PvSuffix.rbv("NumAcquire")]
    num_acquired: A[SignalR[int], PvSuffix("NumAcquired")]
    num_average: A[SignalR[int], PvSuffix("NumAverage_RBV")]
    num_averaged: A[SignalR[int], PvSuffix("NumAveraged_RBV")]
    num_fast_average: A[SignalR[int], PvSuffix("NumFastAverage")]
    sample_time: A[SignalR[float], PvSuffix("SampleTime_RBV")]
    ring_overflows: A[SignalR[int], PvSuffix("RingOverflows")]
    geometry: A[SignalRW[QuadEMGeometry], PvSuffix.rbv("Geometry")]

    # The menu choices vary by controller model.
    range: A[SignalRW[str], PvSuffix.rbv("Range")]
    read_format: A[SignalRW[str], PvSuffix.rbv("ReadFormat")]
    trigger_mode: A[SignalRW[str], PvSuffix.rbv("TriggerMode")]
    num_channels: A[SignalRW[str], PvSuffix.rbv("NumChannels")]
    model: A[SignalR[str], PvSuffix("Model")]
    firmware: A[SignalR[str], PvSuffix("Firmware")]

    # These model-specific controls are never set by the generic acquisition
    # lifecycle.
    bias_state: A[SignalRW[bool], PvSuffix.rbv("BiasState")]
    bias_voltage: A[SignalRW[float], PvSuffix.rbv("BiasVoltage")]
    bias_interlock: A[SignalRW[bool], PvSuffix.rbv("BiasInterlock")]
    hvs_readback: A[SignalR[bool], PvSuffix("HVSReadback")]
    hvv_readback: A[SignalR[float], PvSuffix("HVVReadback")]
    hvi_readback: A[SignalR[float], PvSuffix("HVIReadback")]
    position_offset_x: A[SignalRW[float], PvSuffix("PositionOffsetX")]
    position_offset_y: A[SignalRW[float], PvSuffix("PositionOffsetY")]
    position_scale_x: A[SignalRW[float], PvSuffix("PositionScaleX")]
    position_scale_y: A[SignalRW[float], PvSuffix("PositionScaleY")]

    def __init__(self, prefix: str, name: str = "", *, with_calibration_controls: bool = False) -> None:
        self.current_names = DeviceVector({i: epics_signal_r(str, f"{prefix}CurrentName{i}") for i in range(1, 5)})
        self.current_offsets = DeviceVector(
            {i: epics_signal_rw(float, f"{prefix}CurrentOffset{i}") for i in range(1, 5)}
        )
        self.compute_current_offsets = DeviceVector(
            {i: epics_triggerable_command(f"{prefix}ComputeCurrentOffset{i}.PROC") for i in range(1, 5)}
        )
        self.current_scales = DeviceVector(
            {i: epics_signal_rw(float, f"{prefix}CurrentScale{i}") for i in range(1, 5)}
        )
        self.fast_current_averages = DeviceVector(
            {i: epics_signal_r(float, f"{prefix}Current{i}Ave") for i in range(1, 5)}
        )
        self.fast_sum_x_average = epics_signal_r(float, f"{prefix}SumXAve")
        self.fast_sum_y_average = epics_signal_r(float, f"{prefix}SumYAve")
        self.fast_sum_all_average = epics_signal_r(float, f"{prefix}SumAllAve")
        self.fast_diff_x_average = epics_signal_r(float, f"{prefix}DiffXAve")
        self.fast_diff_y_average = epics_signal_r(float, f"{prefix}DiffYAve")
        self.fast_position_x_average = epics_signal_r(float, f"{prefix}PositionXAve")
        self.fast_position_y_average = epics_signal_r(float, f"{prefix}PositionYAve")
        if with_calibration_controls:
            self.calibration_mode = epics_signal_rw(
                bool, f"{prefix}CalibrationMode_RBV", f"{prefix}CalibrationMode"
            )
            self.adc_offsets = DeviceVector(
                {i: epics_signal_rw(int, f"{prefix}ADCOffset{i}") for i in range(1, 5)}
            )
            self.copy_adc_offsets = epics_triggerable_command(f"{prefix}CopyADCOffsets.PROC")
        self.compute_position_offset_x = epics_triggerable_command(f"{prefix}ComputePosOffsetX.PROC")
        self.compute_position_offset_y = epics_triggerable_command(f"{prefix}ComputePosOffsetY.PROC")
        super().__init__(prefix=prefix, name=name)


class QuadEMStatsIO(NDStatsIO):
    """EPICS IO map for one standard quadEM ``NDStats`` plugin.

    Parameters
    ----------
    prefix : str
        PV prefix of the statistics plugin, such as ``"PREFIX:Current1:"``.
    name : str, optional
        Ophyd device name.
    """

    mean_value: A[SignalR[float], PvSuffix("MeanValue_RBV")]
    sigma: A[SignalR[float], PvSuffix("Sigma_RBV")]
    min_value: A[SignalR[float], PvSuffix("MinValue_RBV")]
    max_value: A[SignalR[float], PvSuffix("MaxValue_RBV")]
    net: A[SignalR[float], PvSuffix("Net_RBV")]


async def _select_internal_trigger_mode(trigger_mode: SignalRW[str]) -> None:
    """Select the internal trigger mode, which quadEM templates always list first.

    Its label depends on the controller model, for example ``Internal``,
    ``Free run``, or ``OFF``. A signal that reports no menu, such as a mock
    signal, is left unchanged.
    """
    datakey = (await trigger_mode.describe())[trigger_mode.name]
    if choices := datakey.get("choices"):
        await trigger_mode.set(choices[0])


@dataclass
class QuadEMInternalTriggerLogic(DetectorTriggerLogic):
    """Configure a single internally triggered quadEM acquisition.

    Parameters
    ----------
    driver : QuadEMDriverIO
        Controller signals to configure.
    stats : Sequence[QuadEMStatsIO]
        Statistics plugins that must receive callbacks for each acquisition.

    Notes
    -----
    Preparation selects the internal trigger mode and single-acquisition mode,
    waits for plugins, enables the supplied statistics callbacks, and enables
    basic statistics computation on those plugins.
    """

    driver: QuadEMDriverIO
    stats: Sequence[QuadEMStatsIO]

    def config_sigs(self) -> set[SignalR]:
        return {
            self.driver.acquire_mode,
            self.driver.integration_time,
            self.driver.averaging_time,
            self.driver.fast_averaging_time,
            self.driver.values_per_read,
            self.driver.num_acquire,
            self.driver.wait_for_plugins,
        }

    async def prepare_internal(self, num: int, livetime: float, deadtime: float) -> None:
        if num != 1:
            raise ValueError("QuadEM only supports one exposure per trigger")
        if deadtime != 0:
            raise ValueError("QuadEM does not support a nonzero deadtime")

        operations = [
            _select_internal_trigger_mode(self.driver.trigger_mode),
            self.driver.acquire_mode.set(QuadEMAcquireMode.SINGLE),
            self.driver.num_acquire.set(1),
            self.driver.wait_for_plugins.set(True),
            *(stats.enable_callbacks.set(EnableDisable.ENABLE) for stats in self.stats),
            *(stats.compute_statistics.set(True) for stats in self.stats),
        ]
        if livetime > 0:
            operations.append(self.driver.averaging_time.set(livetime))
        await asyncio.gather(*operations)

    async def default_trigger_info(self) -> TriggerInfo:
        return TriggerInfo()


class QuadEMAcquireLogic(DetectorAcquireLogic):
    """Start a quadEM acquisition and wait for its busy record to clear.

    Parameters
    ----------
    driver : QuadEMDriverIO
        Controller whose ``Acquire`` record represents acquisition state.

    Notes
    -----
    Both ``stage`` and ``unstage`` stop the IOC. A previous continuous
    acquisition is not restored automatically. Waiting for an acquisition to
    finish fails after the averaging time plus ``DEFAULT_TIMEOUT``, for
    example when the IOC stops receiving samples.
    """

    def __init__(self, driver: QuadEMDriverIO) -> None:
        self.driver = driver
        self.acquire_status: AsyncStatus | None = None

    async def start_acquiring(self) -> None:
        averaging_time = await self.driver.averaging_time.get_value()
        self.acquire_status = await set_and_wait_for_value(
            self.driver.acquire,
            True,
            set_timeout=averaging_time + DEFAULT_TIMEOUT,
            wait_for_set_completion=False,
        )

    async def wait_for_idle(self) -> None:
        if self.acquire_status is not None:
            await self.acquire_status

    async def ensure_ready(self) -> None:
        await stop_busy_record(self.driver.acquire)

    async def ensure_stopped(self) -> None:
        await stop_busy_record(self.driver.acquire)


@dataclass
class _QuadEMSignalsDataProvider(ReadableDataProvider):
    """Read all selected scalar statistics concurrently."""

    signals: Sequence[SignalR]

    async def make_datakeys(self):
        return await merge_gathered_dicts(signal.describe() for signal in self.signals)

    async def make_readings(self):
        return await merge_gathered_dicts(signal.read(cached=False) for signal in self.signals)


@dataclass
class QuadEMStatisticsDataLogic(DetectorDataLogic):
    """Expose selected quadEM statistics as one scalar event.

    Parameters
    ----------
    driver : QuadEMDriverIO
        Controller used to wait for statistics plugins.
    signals : Sequence[SignalR]
        Primary statistic signals included in each event.
    hinted_signals : Sequence[SignalR]
        Subset of ``signals`` advertised as Bluesky hinted fields.
    """

    driver: QuadEMDriverIO
    signals: Sequence[SignalR]
    hinted_signals: Sequence[SignalR]

    async def prepare_single(self, datakey_name: str) -> ReadableDataProvider:
        await self.driver.wait_for_plugins.set(True)
        return _QuadEMSignalsDataProvider(self.signals)

    def get_hinted_fields(self, datakey_name: str) -> Sequence[str]:
        return [signal.name for signal in self.hinted_signals]


class QuadEM(StandardDetector):
    """QuadEM detector with configurable trigger, acquire, and data logic.

    Parameters
    ----------
    driver : QuadEMDriverIO
        Controller IO.
    prefix : str
        PV prefix of the standard statistics plugins, normally the controller
        prefix.
    trigger_logic : DetectorTriggerLogic, optional
        Logic that prepares the IOC for each trigger.
    acquire_logic : DetectorAcquireLogic, optional
        Logic that runs each acquisition.
    data_logic : DetectorDataLogic, optional
        Logic that reads the data of each acquisition. The three logics must
        agree on where the data is captured, so pass all of them or none. With
        none, each trigger runs one internal acquisition and reads the
        standard statistics plugins (``QuadEMInternalTriggerLogic``,
        ``QuadEMAcquireLogic``, ``QuadEMStatisticsDataLogic``).
        ``ContAcqQuadEM`` passes the logics for gated capture while
        acquisition keeps running.
    plugins : Mapping[str, NDPluginBaseIO], optional
        Traditional ADCore plugins keyed by the child attribute name to expose
        on this detector. Construct each plugin with its own PV prefix. Plugins
        are connected but are not automatically scan data or flyer providers.
        For the standard quadEM time-series layout, use ``NDTimeSeriesIO``
        with ``QUADEM_TIME_SERIES_CHANNELS``.
    name : str, optional
        Ophyd device name.

    Raises
    ------
    ValueError
        If only some of the three logics are given.

    Notes
    -----
    The IOC must provide eleven standard ``NDStats`` plugins: four currents,
    sum X/Y/all, difference X/Y, and position X/Y. The default logic also
    needs ``WaitForPlugins``. It makes an internal single-acquisition step
    detector, not a flyer, which always emits all eleven means and hints the
    four current means.

    On the NSLS-II electrometer IOC (``nsls2em-ioc``), the default logic works
    only with a driver that keeps reading the electrometer's data stream while
    acquisition is stopped; older drivers return samples buffered while
    stopped as the first data of the next acquisition.
    """

    def __init__(
        self,
        driver: QuadEMDriverIO,
        prefix: str,
        *,
        trigger_logic: DetectorTriggerLogic | None = None,
        acquire_logic: DetectorAcquireLogic | None = None,
        data_logic: DetectorDataLogic | None = None,
        plugins: Mapping[str, NDPluginBaseIO] | None = None,
        name: str = "",
    ) -> None:
        self.driver = driver
        self.current = DeviceVector({i: QuadEMStatsIO(f"{prefix}Current{i}:") for i in range(1, 5)})
        self.sum_x = QuadEMStatsIO(f"{prefix}SumX:")
        self.sum_y = QuadEMStatsIO(f"{prefix}SumY:")
        self.sum_all = QuadEMStatsIO(f"{prefix}SumAll:")
        self.diff_x = QuadEMStatsIO(f"{prefix}DiffX:")
        self.diff_y = QuadEMStatsIO(f"{prefix}DiffY:")
        self.pos_x = QuadEMStatsIO(f"{prefix}PosX:")
        self.pos_y = QuadEMStatsIO(f"{prefix}PosY:")
        if plugins is not None:
            for plugin_name, plugin in plugins.items():
                setattr(self, plugin_name, plugin)

        if trigger_logic is None and acquire_logic is None and data_logic is None:
            stats = (
                *self.current.values(),
                self.sum_x,
                self.sum_y,
                self.sum_all,
                self.diff_x,
                self.diff_y,
                self.pos_x,
                self.pos_y,
            )
            primary_signals = tuple(stats_plugin.mean_value for stats_plugin in stats)
            hinted_signals = tuple(self.current[index].mean_value for index in self.current)
            trigger_logic = QuadEMInternalTriggerLogic(driver, stats)
            acquire_logic = QuadEMAcquireLogic(driver)
            data_logic = QuadEMStatisticsDataLogic(driver, primary_signals, hinted_signals)
        elif trigger_logic is None or acquire_logic is None or data_logic is None:
            raise ValueError("Pass trigger_logic, acquire_logic, and data_logic together, or none of them")
        self.add_detector_logics(trigger_logic, acquire_logic, data_logic)
        super().__init__(name=name)


#: Fields of a quadEM all-channels block, in array order.
_BLOCK_CHANNELS = (
    "current_1",
    "current_2",
    "current_3",
    "current_4",
    "sum_x",
    "sum_y",
    "sum_all",
    "diff_x",
    "diff_y",
    "pos_x",
    "pos_y",
)

#: NDArray address of the all-channels block in quadEM drivers.
_ALL_CHANNELS_ADDRESS = 11


class QuadEMBlockStatsIO(NDStatsIO):
    """``NDStats`` plugin reading gated all-channels blocks of a quadEM driver.

    Parameters
    ----------
    prefix : str
        PV prefix of the plugin, such as ``"PREFIX:CB1:Stats1:"``.
    name : str, optional
        Ophyd device name.

    Notes
    -----
    A block has one column per channel, so ``ProfileAverageX`` holds the mean
    of each channel over the block. ADCore computes it only while both
    ``ComputeCentroid`` and ``ComputeProfiles`` are on.
    """

    profile_average_x: A[SignalR[Array1D[np.float64]], PvSuffix("ProfileAverageX_RBV")]


@dataclass
class QuadEMContAcqTriggerLogic(DetectorTriggerLogic):
    """Prepare gated capture of a continuously acquiring quadEM.

    Parameters
    ----------
    driver : QuadEMDriverIO
        Controller, which must already acquire continuously.
    cb : NDCircularBuffIO
        Circular buffer gating the all-channels block.
    cb_stats : QuadEMBlockStatsIO
        Statistics plugin reading the circular buffer.

    Notes
    -----
    Preparation never changes the driver. It raises unless the IOC acquires in
    ``Continuous`` mode and, for a nonzero ``livetime``, unless the averaging
    time equals it. It sets the circular buffer to pass one block per trigger
    and enables the profile statistics.
    """

    driver: QuadEMDriverIO
    cb: NDCircularBuffIO
    cb_stats: QuadEMBlockStatsIO

    def config_sigs(self) -> set[SignalR]:
        return {
            self.driver.averaging_time,
            self.driver.values_per_read,
            self.driver.sample_time,
            self.driver.num_average,
        }

    async def prepare_internal(self, num: int, livetime: float, deadtime: float) -> None:
        if num != 1:
            raise ValueError("QuadEM only supports one exposure per trigger")
        if deadtime != 0:
            raise ValueError("QuadEM does not support a nonzero deadtime")
        acquire_mode, acquiring, averaging_time = await asyncio.gather(
            self.driver.acquire_mode.get_value(),
            self.driver.acquire.get_value(),
            self.driver.averaging_time.get_value(),
        )
        if acquire_mode != QuadEMAcquireMode.CONTINUOUS or not acquiring:
            raise RuntimeError(
                f"{self.driver.name} must acquire in {QuadEMAcquireMode.CONTINUOUS.value} mode; "
                "gated capture does not start or change acquisition"
            )
        if livetime and livetime != averaging_time:
            raise ValueError(
                f"{self.driver.averaging_time.name} is {averaging_time} s, but a livetime of "
                f"{livetime} s was requested; gated capture does not change the averaging time"
            )
        await asyncio.gather(
            self.cb.post_count.set(1),
            self.cb_stats.enable_callbacks.set(EnableDisable.ENABLE),
            self.cb_stats.compute_centroid.set(True),
            self.cb_stats.compute_profiles.set(True),
        )

    async def default_trigger_info(self) -> TriggerInfo:
        return TriggerInfo()


class QuadEMContAcqAcquireLogic(DetectorAcquireLogic):
    """Pass one complete block per trigger through the circular buffer.

    Parameters
    ----------
    driver : QuadEMDriverIO
        Continuously acquiring controller.
    cb : NDCircularBuffIO
        Circular buffer gating the all-channels block.
    cb_stats : QuadEMBlockStatsIO
        Statistics plugin reading the circular buffer.
    all_channels_address : int, optional
        NDArray address of the driver's all-channels block: 11 for quadEM
        drivers, 14 for the NSLS-II electrometer IOC (``nsls2em-ioc``).

    Notes
    -----
    Modeled on ophyd-async's ``ADContAcqAcquireLogic``. Staging checks that the
    circular buffer reads the driver's all-channels block and that
    ``cb_stats`` reads the circular buffer, then starts the buffer capturing.
    Each trigger lets the block in progress pass the buffer, because it
    started before the trigger, opens the gate for the next block, and
    completes when ``cb_stats`` has processed that block. ADCore publishes the
    profiles before the plugin's array counter, so the profile then holds that
    block, and it keeps it until the next trigger. Unstaging stops the buffer
    capturing. Acquisition and the live plugins are never touched.
    """

    def __init__(
        self,
        driver: QuadEMDriverIO,
        cb: NDCircularBuffIO,
        cb_stats: QuadEMBlockStatsIO,
        all_channels_address: int = _ALL_CHANNELS_ADDRESS,
    ) -> None:
        self.driver = driver
        self.cb = cb
        self.cb_stats = cb_stats
        self.all_channels_address = all_channels_address
        self.processed_blocks: int | None = None

    async def ensure_ready(self) -> None:
        driver_port, cb_input, cb_port, cb_stats_input = await asyncio.gather(
            self.driver.port_name.get_value(),
            asyncio.gather(self.cb.nd_array_port.get_value(), self.cb.nd_array_address.get_value()),
            self.cb.port_name.get_value(),
            self.cb_stats.nd_array_port.get_value(),
        )
        if tuple(cb_input) != (driver_port, self.all_channels_address):
            raise RuntimeError(
                f"{self.cb.name} reads port {cb_input[0]!r} address {cb_input[1]}, but must read "
                f"the all-channels block, port {driver_port!r} address {self.all_channels_address}"
            )
        if cb_stats_input != cb_port:
            raise RuntimeError(
                f"{self.cb_stats.name} reads port {cb_stats_input!r}, but must read "
                f"the circular buffer port {cb_port!r}"
            )
        await self.ensure_stopped()
        await asyncio.gather(
            self.cb.enable_callbacks.set(EnableDisable.ENABLE),
            self.cb.pre_count.set(0),
            # 0 lets the buffer accept triggers until capturing stops
            self.cb.preset_trigger_count.set(0),
            self.cb.flush_on_soft_trg.set(NDCBFlushOnSoftTrgMode.ON_NEW_IMAGE),
        )
        await set_and_wait_for_value(self.cb.capture, True, wait_for_set_completion=False)

    async def start_acquiring(self) -> None:
        averaging_time, arrived_blocks, processed_blocks = await asyncio.gather(
            self.driver.averaging_time.get_value(),
            self.cb.array_counter.get_value(cached=False),
            self.cb_stats.array_counter.get_value(cached=False),
        )
        # The next block to arrive started before this trigger, so let it pass.
        await wait_for_value(
            self.cb.array_counter,
            lambda count: count > arrived_blocks,
            timeout=averaging_time + DEFAULT_TIMEOUT,
        )
        self.processed_blocks = processed_blocks
        await self.cb.trigger_.set(True)

    async def wait_for_idle(self) -> None:
        if self.processed_blocks is None:
            return
        processed_blocks = self.processed_blocks
        timeout = await self.driver.averaging_time.get_value() + DEFAULT_TIMEOUT
        await asyncio.gather(
            wait_for_value(self.cb.trigger_, False, timeout=timeout),
            wait_for_value(self.cb_stats.array_counter, lambda count: count > processed_blocks, timeout=timeout),
        )

    async def ensure_stopped(self) -> None:
        await stop_busy_record(self.cb.capture)


@dataclass
class _QuadEMBlockMeansProvider(ReadableDataProvider):
    """Split the per-channel means of one block into scalar readings."""

    profile: SignalR[Array1D[np.float64]]
    datakey_name: str

    async def make_datakeys(self):
        return {
            f"{self.datakey_name}-{channel}": DataKey(
                dtype="number", shape=[], dtype_numpy="<f8", source=f"{self.profile.source}[{index}]"
            )
            for index, channel in enumerate(_BLOCK_CHANNELS)
        }

    async def make_readings(self):
        reading = (await self.profile.read(cached=False))[self.profile.name]
        return {
            f"{self.datakey_name}-{channel}": {**reading, "value": float(reading["value"][index])}
            for index, channel in enumerate(_BLOCK_CHANNELS)
        }


@dataclass
class QuadEMBlockMeansDataLogic(DetectorDataLogic):
    """Expose the per-channel means of the last gated block as one event.

    Parameters
    ----------
    cb_stats : QuadEMBlockStatsIO
        Statistics plugin whose ``ProfileAverageX`` holds the means.

    Notes
    -----
    Events contain ``<name>-current_1`` through ``<name>-current_4``,
    ``-sum_x``, ``-sum_y``, ``-sum_all``, ``-diff_x``, ``-diff_y``, ``-pos_x``,
    and ``-pos_y``. The four currents are hinted.
    """

    cb_stats: QuadEMBlockStatsIO

    async def prepare_single(self, datakey_name: str) -> ReadableDataProvider:
        return _QuadEMBlockMeansProvider(self.cb_stats.profile_average_x, datakey_name)

    def get_hinted_fields(self, datakey_name: str) -> Sequence[str]:
        return [f"{datakey_name}-current_{index}" for index in range(1, 5)]


class ContAcqQuadEM(QuadEM):
    """QuadEM that reads one gated block per trigger while acquisition keeps running.

    Parameters
    ----------
    prefix : str
        PV prefix of the controller and its plugins, such as
        ``"XF:09IDC-BI{BPM:1}"``.
    cb_suffix : str, optional
        Suffix of the circular buffer plugin that gates the all-channels block.
    cb_stats_suffix : str, optional
        Suffix of the statistics plugin that reads the circular buffer.
    all_channels_address : int, optional
        NDArray address of the driver's all-channels block: 11 for quadEM
        drivers, 14 for the NSLS-II electrometer IOC (``nsls2em-ioc``).
    with_calibration_controls : bool, optional
        Attach model-specific calibration controls to ``driver``, as for
        ``QuadEMDriverIO``.
    plugins : Mapping[str, NDPluginBaseIO], optional
        Additional ADCore plugins keyed by child attribute name, as for
        ``QuadEM``. ``cb`` and ``cb_stats`` name the capture plugins.
    name : str, optional
        Ophyd device name.

    Notes
    -----
    The IOC must acquire continuously and load a circular buffer (``CB1:``)
    on the all-channels block and a statistics plugin (``CB1:Stats1:``)
    reading it, as the ``nsls2.ioc_deploy`` ``tetramm`` and ``nsls2em`` roles
    do. Each trigger passes the next complete block through the circular
    buffer and reads the mean of every channel of that block, so acquisition,
    the live plugins, and their displays keep running. Events contain the same
    eleven means as ``QuadEM`` under channel names (see
    ``QuadEMBlockMeansDataLogic``).
    """

    def __init__(
        self,
        prefix: str,
        *,
        cb_suffix: str = "CB1:",
        cb_stats_suffix: str = "CB1:Stats1:",
        all_channels_address: int = _ALL_CHANNELS_ADDRESS,
        with_calibration_controls: bool = False,
        plugins: Mapping[str, NDPluginBaseIO] | None = None,
        name: str = "",
    ) -> None:
        driver = QuadEMDriverIO(prefix, with_calibration_controls=with_calibration_controls)
        self.cb = NDCircularBuffIO(f"{prefix}{cb_suffix}")
        self.cb_stats = QuadEMBlockStatsIO(f"{prefix}{cb_stats_suffix}")
        super().__init__(
            driver,
            prefix,
            trigger_logic=QuadEMContAcqTriggerLogic(driver, self.cb, self.cb_stats),
            acquire_logic=QuadEMContAcqAcquireLogic(driver, self.cb, self.cb_stats, all_channels_address),
            data_logic=QuadEMBlockMeansDataLogic(self.cb_stats),
            plugins=plugins,
            name=name,
        )
