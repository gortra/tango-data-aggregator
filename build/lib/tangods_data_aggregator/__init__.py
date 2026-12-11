__all__ = (
    # Classes
    "DataAggregator",
    "RunConfigurator",
    "Run",
    # Reading
    "open_run",
    "run_path",
    "list_runs",
)

import sys
import types
import warnings
from importlib.metadata import version, PackageNotFoundError

try:
    __version__ = version("tangods-data-aggregator")
except PackageNotFoundError:
    warnings.warn("Could not find tangods-data-aggregator version")
    __version__ = "0.0.0"
finally:
    del version, PackageNotFoundError

from .reader import Run, list_runs, open_run, run_path

# The device classes import PyTango, which only the server extra installs, so
# they are loaded on first access. Each lives in a submodule of the same name,
# and importing a submodule sets it as an attribute of the package; the class
# replaces it there.
_DEVICE_CLASSES = ("DataAggregator", "RunConfigurator")


class _Package(types.ModuleType):
    def __setattr__(self, name, value):
        if name in _DEVICE_CLASSES and isinstance(value, types.ModuleType):
            value = getattr(value, name)
        super().__setattr__(name, value)


def __getattr__(name):
    if name in _DEVICE_CLASSES:
        from importlib import import_module

        return getattr(import_module(f".{name}", __name__), name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


sys.modules[__name__].__class__ = _Package
