import importlib
import re
import sys

import ophyd_async
import pytest


# 0.9.0 sorts after the minimum as a string but before it as a version.
@pytest.mark.parametrize("old_version", ["0.9.0", "0.21.4"])
def test_devices_refuse_older_ophyd_async(monkeypatch: pytest.MonkeyPatch, old_version: str) -> None:
    monkeypatch.setattr(ophyd_async, "__version__", old_version)
    monkeypatch.delitem(sys.modules, "nslsii.ophyd_async.devices", raising=False)
    with pytest.raises(ImportError, match=rf"requires ophyd-async>=.*{re.escape(old_version)} is installed"):
        importlib.import_module("nslsii.ophyd_async.devices")
