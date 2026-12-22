# ruff: noqa: E402
from ophyd_async import __version__ as _ophyd_async_version
from packaging.version import Version

# pyproject.toml leaves ophyd-async unpinned, so the minimum version these devices are
# built against is enforced here. With older versions they fail to import, fail at
# construction, or describe their data incorrectly.
_MIN_OPHYD_ASYNC_VERSION = "0.22"
if Version(_ophyd_async_version) < Version(_MIN_OPHYD_ASYNC_VERSION):
    raise ImportError(
        f"nslsii.ophyd_async.devices requires ophyd-async>={_MIN_OPHYD_ASYNC_VERSION}, "
        f"but ophyd-async {_ophyd_async_version} is installed"
    )

from .adcore import NDTimeSeriesIO, NDTimeSeriesNIO
from .quadem import (
    ContAcqQuadEM,
    QuadEM,
    QuadEMAcquireLogic,
    QuadEMBlockMeansDataLogic,
    QuadEMBlockStatsIO,
    QuadEMContAcqAcquireLogic,
    QuadEMContAcqTriggerLogic,
    QuadEMDriverIO,
    QuadEMGeometry,
    QuadEMInternalTriggerLogic,
    QuadEMStatisticsDataLogic,
    QuadEMStatsIO,
    QUADEM_TIME_SERIES_CHANNELS,
)
from .motors import (
    AxisSuffix,
    Encoder,
    KBMirror,
    MotorizedStage,
    XYPitchRollYawStage,
    XYPitchStage,
    XYStage,
    XYThetaStage,
    XYZPitchRollYawStage,
    XYZStage,
    XYZThetaStage,
    XZStage,
    YZStage,
)
from .machine import (
    MockStorageRing,
    NSLS2MasterShutterPermit,
    NSLS2OpsMode,
    NSLS2StorageRing,
)
from .shutter import (
    InterlockAcknowledge,
    MockShutter,
    PPSShutter,
    Shutter,
    ShutterStatus,
)
from .slits import SlitCenter, SlitGap, Slits, move_slits
from .rbd9103 import (
    RBD9103,
    RBD9103Filter,
    RBD9103InRangeState,
    RBD9103Input,
    RBD9103Range,
    RBD9103SamplingMode,
)
from .sr570 import (
    SR570,
    SR570FilterType,
    SR570GainMode,
    SR570HighpassFrequency,
    SR570LowpassFrequency,
    SR570OffsetCalibration,
    SR570OffsetNumber,
    SR570OffsetSign,
    SR570OffsetUnit,
    SR570SensitivityNumber,
    SR570SensitivityUnit,
)
from .eurotherm3k import (
    Eurotherm3k,
    Eurotherm3kLoop,
    Eurotherm3kControlMode,
    Eurotherm3kOnOff,
    Eurotherm3kRampRateUnit,
)
from .xspress3 import (
    Xspress3AcquireLogic,
    Xspress3Channel,
    Xspress3Detector,
    Xspress3DriverIO,
    Xspress3HDFDataLogic,
    Xspress3HDFWriterFactory,
    Xspress3HDFIO,
    Xspress3LevelTriggerMode,
    Xspress3McaRoi,
    Xspress3RoiTimeSeriesControl,
    Xspress3RunFlags,
    Xspress3Sca,
    Xspress3TriggerLogic,
    Xspress3TriggerMode,
)


__all__ = [
    "NDTimeSeriesIO",
    "NDTimeSeriesNIO",
    "ContAcqQuadEM",
    "QuadEM",
    "QuadEMAcquireLogic",
    "QuadEMBlockMeansDataLogic",
    "QuadEMBlockStatsIO",
    "QuadEMContAcqAcquireLogic",
    "QuadEMContAcqTriggerLogic",
    "QuadEMDriverIO",
    "QuadEMGeometry",
    "QuadEMInternalTriggerLogic",
    "QuadEMStatisticsDataLogic",
    "QuadEMStatsIO",
    "QUADEM_TIME_SERIES_CHANNELS",
    "AxisSuffix",
    "Encoder",
    "KBMirror",
    "InterlockAcknowledge",
    "MockShutter",
    "PPSShutter",
    "Shutter",
    "ShutterStatus",
    "MockStorageRing",
    "NSLS2MasterShutterPermit",
    "NSLS2OpsMode",
    "NSLS2StorageRing",
    "MotorizedStage",
    "XYPitchRollYawStage",
    "XYPitchStage",
    "XYStage",
    "XYThetaStage",
    "XYZPitchRollYawStage",
    "XYZStage",
    "XYZThetaStage",
    "XZStage",
    "YZStage",
    "SlitCenter",
    "SlitGap",
    "Slits",
    "move_slits",
    "RBD9103",
    "RBD9103Filter",
    "RBD9103InRangeState",
    "RBD9103Input",
    "RBD9103Range",
    "RBD9103SamplingMode",
    "SR570",
    "SR570FilterType",
    "SR570GainMode",
    "SR570HighpassFrequency",
    "SR570LowpassFrequency",
    "SR570OffsetCalibration",
    "SR570OffsetNumber",
    "SR570OffsetSign",
    "SR570OffsetUnit",
    "SR570SensitivityNumber",
    "SR570SensitivityUnit",
    "Eurotherm3k",
    "Eurotherm3kLoop",
    "Eurotherm3kControlMode",
    "Eurotherm3kOnOff",
    "Eurotherm3kRampRateUnit",
    "Xspress3AcquireLogic",
    "Xspress3Channel",
    "Xspress3Detector",
    "Xspress3DriverIO",
    "Xspress3HDFDataLogic",
    "Xspress3HDFWriterFactory",
    "Xspress3HDFIO",
    "Xspress3LevelTriggerMode",
    "Xspress3McaRoi",
    "Xspress3RoiTimeSeriesControl",
    "Xspress3RunFlags",
    "Xspress3Sca",
    "Xspress3TriggerLogic",
    "Xspress3TriggerMode",
]
