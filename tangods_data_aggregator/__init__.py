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

_DEVICE_CLASSES = ("DataAggregator", "RunConfigurator")


def __getattr__(name):
    # The device classes import PyTango, which only the server extra installs.
    if name in _DEVICE_CLASSES:
        from importlib import import_module

        device_class = getattr(import_module(f".{name}", __name__), name)
        # Importing the submodule bound its module object to this name.
        globals()[name] = device_class
        return device_class
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
