"""
Minimal rate limiter demo (token bucket). No dependencies.
Run:  python rate_limiter_demo.py

Idea: each user has a bucket that holds up to CAPACITY tokens.
Tokens refill at RATE per second. Each request costs 1 token.
No token left = request rejected (this is the "429 Too Many Requests").
"""
import time

RATE = 2        # tokens added per second  -> average of 2 requests/second
CAPACITY = 5    # bucket size              -> bursts of up to 5 allowed


class TokenBucket:
    def __init__(self, rate, capacity):
        self.rate = rate
        self.capacity = capacity
        self.tokens = capacity          # start full
        self.last = time.monotonic()    # last time we refilled

    def allow(self):
        now = time.monotonic()
        # Lazy refill: add tokens for the time that passed since last call
        self.tokens = min(self.capacity, self.tokens + (now - self.last) * self.rate)
        self.last = now
        if self.tokens >= 1:
            self.tokens -= 1
            return True
        return False


START = time.monotonic()
buckets = {}   # one bucket per user, so users do not affect each other


def handle_request(user):
    if user not in buckets:
        buckets[user] = TokenBucket(RATE, CAPACITY)
    bucket = buckets[user]
    ok = bucket.allow()
    picture = '#' * int(bucket.tokens) + '.' * (CAPACITY - int(bucket.tokens))
    status = 'ALLOWED ' if ok else 'REJECTED (429)'
    t = time.monotonic() - START
    print(f'{t:5.2f}s  {user:<6} {status:<15} bucket [{picture}] {bucket.tokens:.2f} tokens left')


print(f'Token bucket: refill {RATE}/sec, capacity {CAPACITY}\n')

print('--- Scene 1: alice sends 8 requests instantly (burst) ---')
for _ in range(8):
    handle_request('alice')

print('\n--- Scene 2: alice waits 1 second, bucket refills 2 tokens ---')
time.sleep(1)
for _ in range(3):
    handle_request('alice')

print('\n--- Scene 3: alice sends 1 request every 0.5s (exactly the refill rate) ---')
for _ in range(5):
    time.sleep(0.5)
    handle_request('alice')

print('\n--- Scene 4: bob is independent of alice ---')
for _ in range(3):
    handle_request('bob')
handle_request('alice')
