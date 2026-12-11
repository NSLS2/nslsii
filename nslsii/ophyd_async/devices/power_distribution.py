"""ophyd-async devices for power distribution: power strips (PDUs) and circuit breakers.

PV names follow the IOCs deployed by the ``nsls2.ioc_deploy`` roles:

* ``apcpdu``: APC PDUs, served by `BaseSNMPIOC <https://github.com/NSLS2/snmp-bnl>`_.
  PVs are ``{SYS}{DEV}<record>``, e.g. ``XF:31ID1-ES{PDU:1}Sw:3-Sel``.
* ``caparoc``: Phoenix Contact CAPAROC circuit breakers, served by
  `caparoc-ioc <https://github.com/NSLS2/caparoc-ioc>`_. PVs are ``{SYS}{DEV}<record>``,
  e.g. ``XF:31ID1-ES{CAPAROC:1}Cmd:CtrlCh3-Cmd``.
"""

from dataclasses import dataclass
from enum import StrEnum

from ophyd_async.core import (
    DEFAULT_TIMEOUT,
    AsyncMovable,
    AsyncStatus,
    Device,
    DeviceVector,
    StandardReadable,
    StrictEnum,
    SubsetEnum,
    wait_for_value,
)
from ophyd_async.core import StandardReadableFormat as Format
from ophyd_async.epics.core import (
    epics_signal_r,
    epics_signal_rw,
    epics_triggerable_command,
)

# APC PDUs


class APCPDUModel(StrEnum):
    """APC PDU models supported by the ``apcpdu`` IOC."""

    AP7900 = "AP7900"
    AP7930 = "AP7930"
    AP8959 = "AP8959"


@dataclass(frozen=True)
class _APCPDULayout:
    #: Number of outlets
    outlets: int
    #: Whether the model reports its line voltage and power factor as read/set pairs
    #: (``apcPdu_voltage1.template``), rather than a single line voltage reading
    #: (``apcPdu_voltage2.template``)
    voltage_and_power_factor: bool


# Each PDU model's outlets and voltage records, as loaded by BaseSNMPIOC's <MODEL>.db
_APC_PDU_MODELS: dict[APCPDUModel, _APCPDULayout] = {
    APCPDUModel.AP7900: _APCPDULayout(outlets=8, voltage_and_power_factor=True),
    APCPDUModel.AP7930: _APCPDULayout(outlets=24, voltage_and_power_factor=True),
    APCPDUModel.AP8959: _APCPDULayout(outlets=24, voltage_and_power_factor=False),
}


class APCOutletState(StrictEnum):
    """States of an APC PDU outlet, and the commands that set them."""

    OFF = "Off"
    ON = "On"
    REBOOT = "Reboot"
    ON_WITH_DELAY = "OnWithDelay"
    OFF_WITH_DELAY = "OffWithDelay"
    REBOOT_WITH_DELAY = "RebootWithDelay"


class APCOutletOnDelay(StrictEnum):
    """How long after the PDU powers up an outlet is switched on."""

    NEVER_ON = "NeverOn"
    IMMEDIATE = "Immediate"
    S15 = "15 Seconds"
    S30 = "30 Seconds"
    S45 = "45 Seconds"
    S60 = "60 Seconds"
    S75 = "75 Seconds"
    S90 = "90 Seconds"
    S105 = "105 Seconds"
    S120 = "120 Seconds"
    S135 = "135 Seconds"
    S150 = "150 Seconds"
    S165 = "165 Seconds"
    S180 = "180 Seconds"
    S200 = "200 Seconds"
    S300 = "300 Seconds"


class APCAllOutletsCommand(StrictEnum):
    """Commands applied to all outlets of an APC PDU at once."""

    OFF = "Off"
    ON = "On"
    ON_SEQUENCE = "On Sequence"
    REBOOT = "Reboot"
    REBOOT_SEQUENCE = "Reboot Sequence"
    OFF_SEQUENCE = "Off Sequence"
    NO_COMMAND = "No Command"


class APCPDULoadStatus(SubsetEnum):
    """Load status of an APC PDU.

    A ``SubsetEnum``, as the record's zero state has no name and isn't listed.
    """

    NORMAL = "Normal"
    LOW = "Low"
    NEAR_OVERLOAD = "NearOverload"
    OVERLOAD = "Overload"


class APCPDUOutlet(StandardReadable, AsyncMovable[bool | APCOutletState]):
    """One outlet of an APC PDU.

    Parameters
    ----------
    prefix : str
        PV prefix of the PDU, ``{SYS}{DEV}``, e.g. ``"XF:31ID1-ES{PDU:1}"``.
    outlet : int
        Outlet number, from 1.
    name : str
        Device name.

    Attributes
    ----------
    state : SignalR[APCOutletState]
        The outlet's state, polled from the PDU every 2 s.
    command : SignalRW[APCOutletState]
        Command sent to the outlet; `set` writes it.
    label : SignalRW[str]
        The outlet's name on the PDU.
    on_delay : SignalRW[APCOutletOnDelay]
        How long after the PDU powers up the outlet is switched on.
    """

    def __init__(self, prefix: str, outlet: int, name: str = ""):
        with self.add_children_as_readables(Format.HINTED_SIGNAL):
            self.state = epics_signal_r(APCOutletState, f"{prefix}Sw:{outlet}-Sts")
        with self.add_children_as_readables(Format.CONFIG_SIGNAL):
            self.label = epics_signal_rw(
                str,
                read_pv=f"{prefix}Sw:Name{outlet}-RB",
                write_pv=f"{prefix}Sw:Name{outlet}-SP",
            )
            self.on_delay = epics_signal_rw(
                APCOutletOnDelay,
                read_pv=f"{prefix}Sw:OnTime{outlet}-Sts",
                write_pv=f"{prefix}Sw:OnTime{outlet}-Sel",
            )
        self.command = epics_signal_rw(APCOutletState, f"{prefix}Sw:{outlet}-Sel")
        super().__init__(name=name)

    @AsyncStatus.wrap
    async def set(self, value: bool | APCOutletState):
        """Switch the outlet on (True) or off (False), or send it another command.

        Switching on or off waits until the outlet's state confirms it. Other commands,
        e.g. a reboot or a delayed switch, are sent without waiting, as the state only
        reaches its final value after the PDU's delay.

        Parameters
        ----------
        value : bool | APCOutletState
            ``True`` or ``APCOutletState.ON`` to switch on, ``False`` or
            ``APCOutletState.OFF`` to switch off, or another `APCOutletState` command.
        """
        if isinstance(value, bool):
            value = APCOutletState.ON if value else APCOutletState.OFF
        if not isinstance(value, APCOutletState):
            raise ValueError(
                f"Can't set {self.name} to {value!r}; expected True/False or an APCOutletState"
            )
        await self.command.set(value)
        if value in (APCOutletState.ON, APCOutletState.OFF):
            await wait_for_value(self.state, value, timeout=DEFAULT_TIMEOUT)


class APCPDU(StandardReadable):
    """APC power distribution unit (PDU), as served by the ``apcpdu`` IOC.

    Parameters
    ----------
    prefix : str
        PV prefix of the PDU, ``{SYS}{DEV}`` from the IOC configuration, e.g.
        ``"XF:31ID1-ES{PDU:1}"``.
    model : APCPDUModel | str
        The PDU model, the ``TYPE`` from the IOC configuration, e.g. ``"AP7900"``.
    name : str
        Device name.

    Attributes
    ----------
    current : SignalR[float]
        Total load current, in A.
    power : SignalR[float]
        Total load power, in W.
    load_status : SignalR[APCPDULoadStatus]
        Whether the load is normal, low, or near or over the PDU's limit.
    max_current : SignalRW[int]
        Current at which the load counts as overloaded, in A.
    warning_current : SignalRW[int]
        Current at which the load counts as near overload, in A.
    voltage : SignalR[float] | SignalR[int]
        Line voltage, in V.
    power_factor : SignalR[float]
        Power factor; only for models with ``voltage_and_power_factor`` records
        (AP7900, AP7930).
    all_outlets : SignalRW[APCAllOutletsCommand]
        Command applied to all outlets at once.
    outlets : DeviceVector[APCPDUOutlet]
        The outlets, from 1.
    """

    def __init__(self, prefix: str, model: APCPDUModel | str, name: str = ""):
        try:
            self.model = APCPDUModel(model)
        except ValueError:
            raise ValueError(
                f"Unsupported APC PDU model {model!r}. "
                f"Supported models: {', '.join(APCPDUModel)}"
            ) from None
        layout = _APC_PDU_MODELS[self.model]
        with self.add_children_as_readables(Format.HINTED_SIGNAL):
            self.current = epics_signal_r(float, f"{prefix}I-I")
            self.power = epics_signal_r(float, f"{prefix}Pwr-I")
        with self.add_children_as_readables():
            self.load_status = epics_signal_r(APCPDULoadStatus, f"{prefix}Pwr-Sts")
            if layout.voltage_and_power_factor:
                self.voltage = epics_signal_r(float, f"{prefix}E-RB")
                self.power_factor = epics_signal_r(float, f"{prefix}Pwr:Factor-RB")
            else:
                self.voltage = epics_signal_r(int, f"{prefix}E-I")
        with self.add_children_as_readables(Format.CONFIG_SIGNAL):
            self.max_current = epics_signal_rw(
                int, read_pv=f"{prefix}I:Max-RB", write_pv=f"{prefix}I:Max-SP"
            )
            self.warning_current = epics_signal_rw(
                int, read_pv=f"{prefix}I:Warn-RB", write_pv=f"{prefix}I:Warn-SP"
            )
        self.all_outlets = epics_signal_rw(APCAllOutletsCommand, f"{prefix}Sw:All-Sel")
        with self.add_children_as_readables():
            self.outlets = DeviceVector(
                {i: APCPDUOutlet(prefix, i) for i in range(1, layout.outlets + 1)}
            )
        super().__init__(name=name)


# CAPAROC circuit breakers

#: Channels and modules served by the ``caparoc`` IOC's ``caparoc_cb.db``
CAPAROC_CHANNELS = 13
CAPAROC_MODULES = 4


class CaparocChannel(StandardReadable, AsyncMovable[bool]):
    """One channel of a CAPAROC circuit breaker.

    The channel's maximum and minimum nominal currents are left out: the IOC names
    channel 12's maximum ``I:MaxNomCh13-I``, duplicating channel 13's, so that PV is
    missing.

    Parameters
    ----------
    prefix : str
        PV prefix of the circuit breaker, ``{SYS}{DEV}``, e.g. ``"XF:31ID1-ES{CAPAROC:1}"``.
    channel : int
        Channel number, from 1.
    name : str
        Device name.

    Attributes
    ----------
    is_on : SignalRW[bool]
        Whether the channel is switched on; `set` writes it.
    load_current : SignalR[float]
        Load current, in A.
    status : SignalR[int]
        The channel's status word.
    error_count : SignalR[int]
        How many errors the channel has counted.
    nominal_current : SignalRW[int]
        The channel's nominal (trip) current, in A.
    reset_error_count : TriggerableCommand
        Resets ``error_count``.
    """

    def __init__(self, prefix: str, channel: int, name: str = ""):
        with self.add_children_as_readables(Format.HINTED_SIGNAL):
            self.is_on = epics_signal_rw(
                bool,
                read_pv=f"{prefix}Sts:CtrlCh{channel}-Sts",
                write_pv=f"{prefix}Cmd:CtrlCh{channel}-Cmd",
            )
            self.load_current = epics_signal_r(float, f"{prefix}I:LoadCh{channel}-I")
        with self.add_children_as_readables():
            self.status = epics_signal_r(int, f"{prefix}Sts:Ch{channel}-Sts")
            self.error_count = epics_signal_r(int, f"{prefix}Cnt:ErrCh{channel}-I")
        with self.add_children_as_readables(Format.CONFIG_SIGNAL):
            self.nominal_current = epics_signal_rw(
                int,
                read_pv=f"{prefix}I:NomCh{channel}-RB",
                write_pv=f"{prefix}I:NomCh{channel}-SP",
            )
        self.reset_error_count = epics_triggerable_command(
            f"{prefix}Rst:ErrCntCh{channel}-Cmd"
        )
        super().__init__(name=name)

    @AsyncStatus.wrap
    async def set(self, value: bool):
        """Switch the channel on (True) or off (False), and wait until its status
        confirms it."""
        if not isinstance(value, bool):
            raise ValueError(f"Can't set {self.name} to {value!r}; expected True or False")
        await self.is_on.set(value)
        await wait_for_value(self.is_on, value, timeout=DEFAULT_TIMEOUT)


class CaparocModule(Device):
    """One module of a CAPAROC circuit breaker.

    Attributes
    ----------
    channel_count : SignalR[int]
        Number of channels on the module.
    product_name : SignalR[str]
        The module's product name.
    reset_errors : TriggerableCommand
        Resets the module's errors.
    """

    def __init__(self, prefix: str, module: int, name: str = ""):
        self.channel_count = epics_signal_r(int, f"{prefix}Cnt:ChMod{module}-I")
        self.product_name = epics_signal_r(str, f"{prefix}Name:Mod{module}-I")
        self.reset_errors = epics_triggerable_command(f"{prefix}Rst:ErrMod{module}-Cmd")
        super().__init__(name=name)


class CaparocCircuitBreaker(StandardReadable):
    """Phoenix Contact CAPAROC electronic circuit breaker, as served by the ``caparoc``
    IOC.

    Parameters
    ----------
    prefix : str
        PV prefix, ``{SYS}{DEV}`` from the IOC configuration, e.g.
        ``"XF:31ID1-ES{CAPAROC:1}"``.
    name : str
        Device name.

    Attributes
    ----------
    total_current : SignalR[float]
        Total current of all channels, in A.
    input_voltage : SignalR[float]
        Input voltage, in V.
    global_status : SignalR[int]
        The system's global status word.
    internal_temperature : SignalR[int]
        Internal temperature, in C.
    nominal_current_sum : SignalR[int]
        Sum of the channels' nominal currents, in A.
    module_count : SignalR[int]
        Number of modules connected.
    product_name : SignalR[str]
        The system's product name.
    channels : DeviceVector[CaparocChannel]
        The channels, from 1.
    modules : DeviceVector[CaparocModule]
        The modules, from 1.
    """

    def __init__(self, prefix: str, name: str = ""):
        with self.add_children_as_readables(Format.HINTED_SIGNAL):
            self.total_current = epics_signal_r(float, f"{prefix}I:Total-I")
        with self.add_children_as_readables():
            self.input_voltage = epics_signal_r(float, f"{prefix}E:Total-I")
            self.global_status = epics_signal_r(int, f"{prefix}Sts:Glb-Sts")
            self.internal_temperature = epics_signal_r(int, f"{prefix}T:In-I")
        with self.add_children_as_readables(Format.CONFIG_SIGNAL):
            self.nominal_current_sum = epics_signal_r(int, f"{prefix}I:NomSum-I")
            self.module_count = epics_signal_r(int, f"{prefix}Cnt:Mod-I")
            self.product_name = epics_signal_r(str, f"{prefix}Name:Mod0-I")
        with self.add_children_as_readables():
            self.channels = DeviceVector(
                {i: CaparocChannel(prefix, i) for i in range(1, CAPAROC_CHANNELS + 1)}
            )
        self.modules = DeviceVector(
            {i: CaparocModule(prefix, i) for i in range(1, CAPAROC_MODULES + 1)}
        )
        super().__init__(name=name)
