
import time
import threading
from abc import ABC, abstractmethod
from dataclasses import dataclass


class FakeClock:
    def __init__(self, start: float = 1000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@dataclass
class Decision:
    allowed: bool
    remaining: float
    retry_after: float = 0.0


class RateLimiter(ABC):
    @abstractmethod
    def allow(self, key: str, cost: int = 1) -> Decision:
        ...


class FixedWindowLimiter(RateLimiter):
    def __init__(self, limit, window_s, clock=time.monotonic):
        self.limit, self.window, self.clock = limit, window_s, clock
        self.lock = threading.Lock()
        self.counters = {}

    def allow(self, key, cost=1):
        now = self.clock()
        wid = int(now // self.window)
        with self.lock:
            w, c = self.counters.get(key, (wid, 0))
            if w != wid:
                w, c = wid, 0
            if c + cost > self.limit:
                self.counters[key] = (w, c)
                retry = (wid + 1) * self.window - now
                return Decision(False, float(self.limit - c), retry)
            self.counters[key] = (w, c + cost)
            return Decision(True, float(self.limit - c - cost))


class SlidingWindowCounter(RateLimiter):
    def __init__(self, limit, window_s, clock=time.monotonic):
        self.limit, self.window, self.clock = limit, window_s, clock
        self.lock = threading.Lock()
        self.state = {}

    def allow(self, key, cost=1):
        now = self.clock()
        wid = int(now // self.window)
        frac = (now % self.window) / self.window

        with self.lock:
            s = self.state.get(key) or [wid, 0, 0]
            if wid != s[0]:
                s[2] = s[1] if wid - s[0] == 1 else 0
                s[1] = 0
                s[0] = wid
            self.state[key] = s
            estimated = s[2] * (1 - frac) + s[1]
            if estimated + cost > self.limit:
                return Decision(False, max(0.0, self.limit - estimated), self.window * (1 - frac))
            s[1] += cost
            return Decision(True, self.limit - estimated - cost)


class TokenBucketLimiter(RateLimiter):
    def __init__(self, rate, capacity, clock=time.monotonic):
        self.rate, self.capacity, self.clock = rate, capacity, clock
        self.lock = threading.Lock()
        self.buckets = {}

    def allow(self, key, cost=1):
        now = self.clock()
        with self.lock:
            tokens, last = self.buckets.get(key, (float(self.capacity), now))
            tokens = min(float(self.capacity), tokens + (now - last) * self.rate)
            if tokens >= cost:
                self.buckets[key] = (tokens - cost, now)
                return Decision(True, tokens - cost)
            self.buckets[key] = (tokens, now)
            return Decision(False, tokens, (cost - tokens) / self.rate)


class LeakyBucketLimiter(RateLimiter):
    def __init__(self, leak_rate, capacity, clock=time.monotonic):
        self.leak_rate, self.capacity, self.clock = leak_rate, capacity, clock
        self.lock = threading.Lock()
        self.state = {}

    def allow(self, key, cost=1):
        now = self.clock()
        with self.lock:
            lvl, lst = self.state.get(key, (0.0, now))
            lvl = max(0.0, lvl - (now - lst) * self.leak_rate)
            if lvl + cost > self.capacity:
                self.state[key] = (lvl, now)
                retry = (lvl + cost - self.capacity) / self.leak_rate
                return Decision(False, self.capacity - lvl, retry)
            self.state[key] = (lvl + cost, now)
            return Decision(True, self.capacity - lvl - cost)


def run_check(label: str, limiter: RateLimiter, clock: FakeClock, steps: list[tuple[float, str, int]]) -> None:
    print(f"\n=== {label} ===")
    for advance_s, key, cost in steps:
        if advance_s > 0:
            clock.advance(advance_s)
        dec = limiter.allow(key, cost)
        print(
            f"t={clock.now:6.1f}s | key={key} cost={cost} -> "
            f"allowed={str(dec.allowed):5s} | remaining={dec.remaining:6.2f} | retry_after={dec.retry_after:5.2f}s"
        )


def test_concurrency_fixed_window() -> None:
    print("\n=== Concurrency Check: FixedWindowLimiter (limit=10, 50 threads) ===")
    clock = FakeClock(100.0)
    limiter = FixedWindowLimiter(limit=10, window_s=60.0, clock=clock)
    results = []
    results_lock = threading.Lock()

    def worker() -> None:
        d = limiter.allow("shared_key", cost=1)
        with results_lock:
            results.append(d.allowed)

    threads = [threading.Thread(target=worker) for _ in range(50)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    allowed_count = sum(1 for r in results if r)
    denied_count = len(results) - allowed_count
    print(f"Total calls={len(results)} | allowed={allowed_count} | denied={denied_count}")
    print("Internal counters:", limiter.counters)


if __name__ == "__main__":
    # 1. Fixed Window: limit=3 per 10s window starting at t=100.0 (window 10: 100..110)
    clk1 = FakeClock(100.0)
    fw = FixedWindowLimiter(limit=3, window_s=10.0, clock=clk1)
    run_check("FixedWindowLimiter", fw, clk1, [
        (0.0, "user1", 1),
        (2.0, "user1", 2),
        (1.0, "user1", 1),   # should deny (3/3 used)
        (7.5, "user1", 1),   # advances to t=110.5 -> new window 11, should allow
    ])
    print("FixedWindow internal state:", fw.counters)

    # 2. Sliding Window Counter: limit=4 per 10s window
    clk2 = FakeClock(100.0)
    sw = SlidingWindowCounter(limit=4, window_s=10.0, clock=clk2)
    run_check("SlidingWindowCounter", sw, clk2, [
        (0.0, "user1", 4),   # 4 in window 10
        (8.0, "user1", 1),   # t=108.0 -> window 11 starts at 110; at 108 we're still in window 10 -> deny
        (2.5, "user1", 1),   # t=110.5 -> frac=0.05 in window 11; prev=4 weighted by 0.95 -> ~3.8 -> deny
        (5.0, "user1", 1),   # t=115.5 -> frac=0.55 in window 11; prev=4 weighted by 0.45 -> 1.8 + 1 <= 4 -> allow
    ])
    print("SlidingWindow internal state:", sw.state)

    # 3. Token Bucket: rate=2 tokens/sec, capacity=5
    clk3 = FakeClock(100.0)
    tb = TokenBucketLimiter(rate=2.0, capacity=5, clock=clk3)
    run_check("TokenBucketLimiter", tb, clk3, [
        (0.0, "user1", 3),   # 2.0 tokens left
        (0.0, "user1", 3),   # only 2.0 available -> deny, retry_after=0.5s
        (0.5, "user1", 3),   # +1.0 token -> 3.0 available -> allow, 0.0 left
        (3.0, "user1", 10),  # capped at capacity=5 -> deny
    ])
    print("TokenBucket internal state:", tb.buckets)

    # 4. Leaky Bucket: leak_rate=2 units/sec, capacity=5
    clk4 = FakeClock(100.0)
    lb = LeakyBucketLimiter(leak_rate=2.0, capacity=5, clock=clk4)
    run_check("LeakyBucketLimiter", lb, clk4, [
        (0.0, "user1", 4),   # level=4.0 -> allow
        (0.0, "user1", 2),   # 4.0 + 2 > 5 -> deny
        (1.0, "user1", 2),   # leaked 2.0 -> level=2.0; 2.0 + 2 <= 5 -> allow (level becomes 4.0)
        (2.5, "user1", 1),   # leaked 5.0 -> level=0.0 -> allow (level becomes 1.0)
    ])
    print("LeakyBucket internal state:", lb.state)

    test_concurrency_fixed_window()

