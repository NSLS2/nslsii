from typing import Annotated as A

from ophyd_async.core import SignalRW, StandardReadable, StrictEnum, TriggerableCommand
from ophyd_async.core import StandardReadableFormat as Format
from ophyd_async.epics.core import EpicsDevice, PvSuffix

# Enum values must match the mbbo/bo state strings in SR570.template (deployed by
# the nsls2.ioc_deploy sr570 role) exactly, including leading whitespace.


class SR570SensitivityNumber(StrictEnum):
    S_1 = "1"
    S_2 = "2"
    S_5 = "5"
    S_10 = "10"
    S_20 = "20"
    S_50 = "50"
    S_100 = "100"
    S_200 = "200"
    S_500 = "500"


class SR570SensitivityUnit(StrictEnum):
    PA_PER_V = "pA/V"
    NA_PER_V = "nA/V"
    UA_PER_V = "uA/V"
    MA_PER_V = "mA/V"


class SR570OffsetNumber(StrictEnum):
    O_1 = "1"
    O_2 = "2"
    O_5 = "5"
    O_10 = "10"
    O_20 = "20"
    O_50 = "50"
    O_100 = "100"
    O_200 = "200"
    O_500 = "500"


class SR570OffsetUnit(StrictEnum):
    PA = "pA"
    NA = "nA"
    UA = "uA"
    MA = "mA"


class SR570OffsetSign(StrictEnum):
    POSITIVE = "+"
    NEGATIVE = "-"


class SR570OffsetCalibration(StrictEnum):
    CALIBRATED = "CAL"
    UNCALIBRATED = "UNCAL"


class SR570FilterType(StrictEnum):
    NO_FILTER = "  No filter"
    HIGHPASS_6DB = " 6 dB highpass"
    HIGHPASS_12DB = "12 dB highpass"
    BANDPASS_6DB = " 6 dB bandpass"
    LOWPASS_6DB = " 6 dB lowpass"
    LOWPASS_12DB = "12 dB lowpass"


class SR570LowpassFrequency(StrictEnum):
    F_0_03_HZ = "  0.03 Hz"
    F_0_1_HZ = "  0.1 Hz"
    F_0_3_HZ = "  0.3 Hz"
    F_1_HZ = "  1   Hz"
    F_3_HZ = "  3   Hz"
    F_10_HZ = " 10   Hz"
    F_30_HZ = " 30   Hz"
    F_100_HZ = "100   Hz"
    F_300_HZ = "300   Hz"
    F_1_KHZ = "  1   kHz"
    F_3_KHZ = "  3   kHz"
    F_10_KHZ = " 10   kHz"
    F_30_KHZ = " 30   kHz"
    F_100_KHZ = "100   kHz"
    F_300_KHZ = "300   kHz"
    F_1_MHZ = "  1   MHz"


class SR570HighpassFrequency(StrictEnum):
    F_0_03_HZ = "  0.03 Hz"
    F_0_1_HZ = "  0.1 Hz"
    F_0_3_HZ = "  0.3 Hz"
    F_1_HZ = "  1   Hz"
    F_3_HZ = "  3   Hz"
    F_10_HZ = " 10   Hz"
    F_30_HZ = " 30   Hz"
    F_100_HZ = "100   Hz"
    F_300_HZ = "300   Hz"
    F_1_KHZ = "  1   kHz"
    F_3_KHZ = "  3   kHz"
    F_10_KHZ = " 10   kHz"


class SR570GainMode(StrictEnum):
    LOW_NOISE = "LOW NOISE"
    HIGH_BANDWIDTH = "HIGH BW"
    LOW_DRIFT = "LOW DRIFT"


class SR570(StandardReadable, EpicsDevice):
    """SRS SR570 current preamplifier, as served by the nsls2.ioc_deploy sr570 IOC.

    The instrument is write-only, so the IOC has no readbacks: every signal is a
    setpoint and is reported in ``read_configuration()``. ``prefix`` is the IOC's
    ``PREFIX`` (``$(SYS)$(DEV)``, e.g. ``XF:07ID-ES{SR570:01}``).
    """

    sensitivity_num: A[SignalRW[SR570SensitivityNumber], PvSuffix("sens_num"), Format.CONFIG_SIGNAL]
    sensitivity_unit: A[SignalRW[SR570SensitivityUnit], PvSuffix("sens_unit"), Format.CONFIG_SIGNAL]
    gain_mode: A[SignalRW[SR570GainMode], PvSuffix("gain_mode"), Format.CONFIG_SIGNAL]
    invert: A[SignalRW[bool], PvSuffix("invert_on"), Format.CONFIG_SIGNAL]
    blank: A[SignalRW[bool], PvSuffix("blank_on"), Format.CONFIG_SIGNAL]

    offset_on: A[SignalRW[bool], PvSuffix("offset_on"), Format.CONFIG_SIGNAL]
    offset_sign: A[SignalRW[SR570OffsetSign], PvSuffix("offset_sign"), Format.CONFIG_SIGNAL]
    offset_num: A[SignalRW[SR570OffsetNumber], PvSuffix("offset_num"), Format.CONFIG_SIGNAL]
    offset_unit: A[SignalRW[SR570OffsetUnit], PvSuffix("offset_unit"), Format.CONFIG_SIGNAL]
    offset_cal: A[SignalRW[SR570OffsetCalibration], PvSuffix("offset_cal"), Format.CONFIG_SIGNAL]
    # Uncalibrated offset vernier, -1000 to 1000 (+/-100.0% of the offset)
    offset_uncal: A[SignalRW[int], PvSuffix("off_u_put"), Format.CONFIG_SIGNAL]

    bias_on: A[SignalRW[bool], PvSuffix("bias_on"), Format.CONFIG_SIGNAL]
    # Bias voltage in mV, -5000 to 5000
    bias: A[SignalRW[int], PvSuffix("bias_put"), Format.CONFIG_SIGNAL]

    filter_type: A[SignalRW[SR570FilterType], PvSuffix("filter_type"), Format.CONFIG_SIGNAL]
    lowpass_freq: A[SignalRW[SR570LowpassFrequency], PvSuffix("low_freq"), Format.CONFIG_SIGNAL]
    highpass_freq: A[SignalRW[SR570HighpassFrequency], PvSuffix("high_freq"), Format.CONFIG_SIGNAL]

    # Re-send all settings to the instrument
    init: A[TriggerableCommand, PvSuffix("init.PROC")]
    # Reset the instrument to its defaults (*RST)
    reset: A[TriggerableCommand, PvSuffix("reset.PROC")]
    # Reset the filter capacitors to clear an overload (ROLD)
    filter_reset: A[TriggerableCommand, PvSuffix("filter_reset.PROC")]

    def __init__(self, prefix: str, name: str = ""):
        super().__init__(prefix=prefix, name=name)
