"""The timing rule of spec 08 section 13.2, shared by BD-19 and BD-15.

``t(n)`` is the minimum over cold calls at ``n`` characters. Each doubling meets
``t(2n) <= 2.5 * t(n) + 25 ms``, and 64 KiB returns within 1,000 ms. The
allowance absorbs a scheduling stall; a quadratic cost still breaks the rule.
A trace function (coverage) is paused while a call is timed, because its cost per
line is not the library's.
"""

from __future__ import annotations

import sys
import time
from collections.abc import Callable

SIZES = (16_384, 32_768, 65_536)


def broken_bounds(
    run: Callable[[str], object], make: Callable[[int], str], calls: int = 7
) -> list[str]:
    """Run ``run`` on ``make(n)`` for 16, 32 and 64 KiB; name each bound it breaks."""
    best: list[float] = []
    for size in SIZES:
        piece = make(size)
        assert len(piece) == size
        times = []
        for _ in range(calls):
            tracer = sys.gettrace()
            sys.settrace(None)
            try:
                start = time.perf_counter()
                run(piece)
                times.append(time.perf_counter() - start)
            finally:
                sys.settrace(tracer)
        best.append(min(times))
    broken = [
        f"t({2 * n}) = {after * 1e3:.0f} ms against t({n}) = {before * 1e3:.0f} ms"
        for n, before, after in zip(SIZES, best, best[1:], strict=False)
        if after > 2.5 * before + 0.025
    ]
    if best[-1] > 1.0:
        broken.append(f"t({SIZES[-1]}) = {best[-1] * 1e3:.0f} ms")
    return broken
