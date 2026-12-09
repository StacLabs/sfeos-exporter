"""sfeos-exporter package."""

from importlib.metadata import PackageNotFoundError, version

__all__ = ["__version__"]

try:
    __version__ = version("sfeos-exporter")
except PackageNotFoundError:  # source tree without an installed dist
    __version__ = "0.0.0.dev0"
