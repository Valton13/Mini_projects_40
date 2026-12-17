import time
import threading
from abc import ABC, abstractmethod
from collections import deque
from dataclasses import dataclass


import asyncio
class AsyncTokenBuck:
    def __init__(self , rate , capacity):
        self.rate , self.capacity  =rate , capacity
        self.tokens ,self.last = capacity , time.monotonic()
        self.lock = asyncio.Lock()

    async def acquire(self ,cost = 1):
        while True:
            async with self.lock:
                now = time.monotonic()
                self.tokens = min(self.capacity , self.tokens + (now -self.last) * self.rate)
                self.last = now
                if self.tokens >= cost:
                    self.tokens -= cost
                    return 
                wait = (cost - self.tokens) / self.rate
            await asyncio.sleep(wait)
async def main():
    bucket = AsyncTokenBuck(rate = 5 , capacity=5)
    async def wroker(i):
        await bucket.acquire()
        print(i , round(time.monotonic() , 2))
    await asyncio.gather(*(wroker(i) for i in range(15)))

asyncio.run(main())
