"""Circuit breaker (closed -> open -> half-open -> closed).

Each gateway replica keeps its own breaker per backend. That is deliberate:
breakers react to what *this* replica observes, need no coordination, and keep
working when Redis is down.
"""

from __future__ import annotations

import time
from typing import Callable

CLOSED, OPEN, HALF_OPEN = "closed", "open", "half_open"
STATE_VALUE = {CLOSED: 0, HALF_OPEN: 1, OPEN: 2}


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout_s: float = 10.0,
        half_open_max_calls: int = 1,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout_s = recovery_timeout_s
        self.half_open_max_calls = half_open_max_calls
        self._clock = clock
        self.state = CLOSED
        self.consecutive_failures = 0
        self.opened_at = 0.0
        self.half_open_in_flight = 0
        self.trips = 0

    def allow_request(self) -> bool:
        if self.state == OPEN:
            if self._clock() - self.opened_at < self.recovery_timeout_s:
                return False
            self.state = HALF_OPEN
            self.half_open_in_flight = 0
        if self.state == HALF_OPEN:
            # Only let a few probe requests through to test recovery.
            if self.half_open_in_flight >= self.half_open_max_calls:
                return False
            self.half_open_in_flight += 1
        return True

    def record_success(self) -> None:
        self.consecutive_failures = 0
        if self.state == HALF_OPEN:
            self.state = CLOSED
            self.half_open_in_flight = 0

    def record_failure(self) -> None:
        if self.state == HALF_OPEN:
            self._open()
            return
        self.consecutive_failures += 1
        if self.state == CLOSED and self.consecutive_failures >= self.failure_threshold:
            self._open()

    def _open(self) -> None:
        self.state = OPEN
        self.opened_at = self._clock()
        self.half_open_in_flight = 0
        self.trips += 1
