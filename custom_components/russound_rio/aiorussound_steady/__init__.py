"""
.. include:: ../README.md
"""

from .exceptions import (
    RussoundError,
    CommandError,
    CommandTimeoutError,
    UncachedVariableError,
    UnsupportedFeatureError,
    UnsupportedRussoundVersionError,
)
from .connection import RussoundTcpConnectionHandler

__all__ = [
    "RussoundError",
    "CommandError",
    "CommandTimeoutError",
    "UnsupportedFeatureError",
    "UnsupportedRussoundVersionError",
    "UncachedVariableError",
    "RussoundTcpConnectionHandler",
    "rio",

]
