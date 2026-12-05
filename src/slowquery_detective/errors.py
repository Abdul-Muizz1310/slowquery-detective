"""Exception types of the public API (spec 08 section 4.4). Standard library only."""

from __future__ import annotations

__all__: list[str] = []  # internal module: import the public names from the root


class MissingExtraError(ImportError):
    """An optional extra is not installed. The message names the extra and the fix."""


class StoreSchemaTooNewError(RuntimeError):
    """The store holds a schema version newer than this library knows."""
