"""Gateway reliability policy — THIS is the file you edit (Parts B and C).

The frozen gateway (vlab/gateway.py) imports this module and calls the hooks
below on every request. The starter version runs, but it is naive on purpose:
no retry, no circuit breaker, no per-tenant limit, no load shedding. Measure
it first (`make baseline`, `make chaos`), then improve one hook at a time and
measure again. Keep every change you can justify with a number.

Rules: standard library only; do not import from vlab/; keep hook signatures.
"""
from __future__ import annotations

import random
import threading
import time

# --------------------------------------------------------------------------
# Tunables. The lab reads these; justify each value in REPORT.md.
# --------------------------------------------------------------------------
CONFIG = {
    "primary_model": "main-large",
    "fallback_model": "fallback-small",  # degrade to the small model when main fails/breaker open
    "max_attempts": 3,               # total tries per model (1 = no retry)
    "request_timeout_s": 10.0,       # per provider call
    "max_inflight": 14,              # gateway concurrency cap (C)
    "tenant_rate_per_s": 9.0,        # token-bucket refill per tenant, requests/s (C)
    "tenant_burst": 18,              # token-bucket capacity per tenant (C)
    "shed_p95_ttft_ms": 800.0,       # latency guard for should_shed (C)
    "breaker_failure_threshold": 5,  # consecutive failures that open the breaker (B)
    "breaker_reset_s": 2.0,          # how long the breaker stays open (B)
}


# --------------------------------------------------------------------------
# B1 · Retry with backoff
# --------------------------------------------------------------------------
def backoff_delay(attempt: int, retry_after_s: float | None, rng: random.Random) -> float:
    """Seconds to wait before retry number `attempt` (1 = first retry).

    `retry_after_s` is the provider's `retry-after` header when it sent a 429,
    else None.

    * With retry-after: honour it. Retrying earlier only earns another 429 and
      burns provider quota. (429 is not in is_retryable, see REPORT B3, so this
      branch only matters if that decision is reversed.)
    * Otherwise: exponential backoff with full jitter, U(0, min(cap, base*2^(n-1)))
      with base 50 ms and cap 250 ms. Two retries add at most 0.05 + 0.10 s, so
      a retried request still fits under the 800 ms TTFT SLO when main-large's
      first token takes ~0.12-0.16 s.
    """
    if retry_after_s is not None:
        return max(0.0, float(retry_after_s))
    return rng.uniform(0.0, min(0.25, 0.05 * (2 ** (attempt - 1))))


def is_retryable(status: int) -> bool:
    """Retry only transient server-side failures: 500/502/503 (overloaded or
    broken stream) and 504 (timeout). Never retry 4xx: 400/401/403/404 give the
    same answer every time, and 429 means "send less", so an immediate retry
    only adds load (the measured trade-off is in REPORT B3)."""
    return status in (500, 502, 503, 504)


# --------------------------------------------------------------------------
# B2 · Circuit breaker (one instance per model)
# --------------------------------------------------------------------------
class CircuitBreaker:
    """Three-state breaker, thread-safe.

    closed  --N consecutive failures-->  open  --reset_s elapsed-->  half_open
    half_open lets exactly one probe through: success -> closed, failure -> open.
    While open, allow() is False, so the gateway skips straight to the fallback
    model and does not spend time or provider calls on a dead model."""

    def __init__(self, failure_threshold: int, reset_s: float):
        self.failure_threshold = failure_threshold
        self.reset_s = reset_s
        self.state = "closed"
        self.failures = 0              # consecutive failures while closed
        self.opened_at = 0.0           # monotonic time the breaker last opened
        self.probe_started = None      # monotonic time the half-open probe was let through
        self.lock = threading.Lock()   # allow()/record() run on many gateway threads

    def _open(self, t: float) -> None:
        self.state = "open"
        self.opened_at = t
        self.probe_started = None

    def allow(self) -> bool:
        with self.lock:
            t = time.monotonic()
            if self.state == "closed":
                return True
            if self.state == "open":
                if t - self.opened_at < self.reset_s:
                    return False
                self.state = "half_open"      # reset_s elapsed: let exactly one probe through
                self.probe_started = t
                return True
            # half_open: one probe already in flight; reject others until it reports.
            # Safety valve: if the probe never reported within reset_s, allow a new one.
            if self.probe_started is not None and t - self.probe_started >= self.reset_s:
                self.probe_started = t
                return True
            return False

    def record(self, success: bool) -> None:
        with self.lock:
            if success:
                self.state = "closed"
                self.failures = 0
                self.probe_started = None
                return
            if self.state == "half_open":
                self._open(time.monotonic())  # probe failed: back to open for another reset_s
            elif self.state == "closed":
                self.failures += 1
                if self.failures >= self.failure_threshold:
                    self._open(time.monotonic())
            # state == "open": late failures from calls admitted earlier do not extend the timer


# --------------------------------------------------------------------------
# C1 · Per-tenant token bucket
# --------------------------------------------------------------------------
class TokenBucket:
    """Requests-per-second limit for one tenant (in-process, per replica).
    Refills `rate_per_s` tokens/s up to `burst` using monotonic time; each
    request takes one token. Refill and take happen atomically under a lock."""

    def __init__(self, rate_per_s: float, burst: int):
        self.rate_per_s = float(rate_per_s)
        self.burst = float(burst)
        self.lock = threading.Lock()
        self.tokens = float(burst)        # start full so a quiet tenant can burst
        self.ts = time.monotonic()

    def allow(self) -> bool:
        with self.lock:                   # refill + take is one atomic step
            t = time.monotonic()
            self.tokens = min(self.burst, self.tokens + (t - self.ts) * self.rate_per_s)
            self.ts = t
            if self.tokens >= 1.0:
                self.tokens -= 1.0
                return True
            return False


# --------------------------------------------------------------------------
# C2 · Admission control / load shedding
# --------------------------------------------------------------------------
def should_shed(inflight: int, recent_p95_ttft_ms: float | None) -> bool:
    """Called before a request is admitted. Return True to answer 503 now
    (fast failure) instead of queueing a request that will miss the SLO anyway.
    `inflight` = requests currently inside the gateway; `recent_p95_ttft_ms` =
    p95 TTFT of the last ~50 completed requests (None until enough data).

    Hard cap: main-large has 6 decode slots and ~0.4 s service time, so about
    14 requests in flight (6 decoding + ~8 queued) is the most it can hold
    while TTFT stays under the SLO. Anything beyond that gets a fast 503."""
    cap = int(CONFIG["max_inflight"])
    if inflight >= cap:
        return True
    # Latency guard: when recent p95 TTFT is already over the SLO, the provider
    # queue is long; admit only up to half the cap until it drains.
    if recent_p95_ttft_ms is not None and recent_p95_ttft_ms > CONFIG["shed_p95_ttft_ms"]:
        return inflight >= cap // 2
    return False


def now() -> float:
    return time.monotonic()
