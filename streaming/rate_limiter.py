"""Process-local async sliding-window rate limiter for Groq API requests.

Notes:
- Enforces requests-per-minute (RPM) using monotonic time and an asyncio.Semaphore
  for concurrent in-flight requests.
- Provider token-per-minute (TPM) limits are separate from request-count limits;
  long feedback prompts or large outputs can still trigger provider 429s.
- Limits are process-local and do not coordinate across multiple worker processes
  or separate FastAPI instances.
"""

import asyncio
from collections import deque
import time
from typing import Any, Callable


class SlidingWindowRateLimiter:
    """Async sliding-window RPM rate limiter with Retry-After and cancellation support."""

    def __init__(
        self,
        max_requests_per_minute: int = 10,
        max_concurrent: int = 2,
        window_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Any] = asyncio.sleep,
    ) -> None:
        if max_requests_per_minute <= 0:
            raise ValueError("max_requests_per_minute must be positive.")
        if max_concurrent <= 0:
            raise ValueError("max_concurrent must be positive.")

        self._max_rpm = max_requests_per_minute
        self._window = window_seconds
        self._clock = clock
        self._sleep = sleep
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._lock = asyncio.Lock()
        self._timestamps: deque[float] = deque()
        self._blocked_until: float = 0.0

    def notify_retry_after(self, delay_seconds: float) -> None:
        """Pause new acquisitions across this worker for provider Retry-After seconds."""
        if delay_seconds > 0:
            until = self._clock() + delay_seconds
            if until > self._blocked_until:
                self._blocked_until = until

    async def acquire_slot(self, stop_event: asyncio.Event | None = None) -> None:
        """Wait until both RPM window capacity and Retry-After allow a request."""
        while True:
            if stop_event is not None and stop_event.is_set():
                raise asyncio.CancelledError("Rate limiter cancelled due to shutdown.")

            wait_for = 0.0
            async with self._lock:
                now = self._clock()
                if now < self._blocked_until:
                    wait_for = self._blocked_until - now
                else:
                    cutoff = now - self._window
                    while self._timestamps and self._timestamps[0] <= cutoff:
                        self._timestamps.popleft()

                    if len(self._timestamps) < self._max_rpm:
                        self._timestamps.append(now)
                        return

                    oldest = self._timestamps[0]
                    wait_for = max(0.01, (oldest + self._window) - now)

            if stop_event is not None:
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=wait_for)
                    raise asyncio.CancelledError("Rate limiter cancelled due to shutdown.")
                except asyncio.TimeoutError:
                    continue
            else:
                await self._sleep(wait_for)

    async def __aenter__(self) -> "SlidingWindowRateLimiter":
        await self._semaphore.acquire()
        try:
            await self.acquire_slot()
        except BaseException:
            self._semaphore.release()
            raise
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._semaphore.release()
