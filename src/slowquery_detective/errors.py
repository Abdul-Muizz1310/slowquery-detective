"""Exception types of the public API (spec 08 section 4.4). Standard library only."""

from __future__ import annotations

__all__ = ["MissingExtraError", "StoreSchemaTooNewError"]


class MissingExtraError(ImportError):
    """An optional extra is not installed. The message names the extra and the fix."""


class StoreSchemaTooNewError(RuntimeError):
    """The store's schema comes from a newer release. This one never writes to it."""

    def __init__(self, found: int, supported: int) -> None:
        super().__init__(
            f"the slowquery store is at schema version {found}; this release knows {supported}"
        )
        self.found = found
        self.supported = supported
