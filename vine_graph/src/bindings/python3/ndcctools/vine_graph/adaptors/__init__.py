"""Adaptors that convert graphs of other systems into tasks."""

from .dask_adaptor import from_dask

__all__ = ["from_dask"]
