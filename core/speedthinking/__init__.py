"""Speedthinking SDK: flight recorder and execution replay for Python web services."""

from speedthinking.middleware import STMiddleware
from speedthinking.runtime import configure, deps

__all__ = ["STMiddleware", "configure", "deps"]
__version__ = "0.1.0"
