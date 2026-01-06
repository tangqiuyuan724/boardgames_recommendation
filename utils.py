import asyncio
import time


class RateLimiter:
    """全局限流器：确保所有 Worker 加起来的请求频率不超过限制"""

    def __init__(self, min_interval: float = 2.0,logger=None):
        self.min_interval = min_interval
        self.last_request_time = 0
        self._lock = asyncio.Lock()
        self.logger = logger

    async def wait(self):
        async with self._lock:
            # 计算距离上次请求过去了多久
            elapsed = time.monotonic() - self.last_request_time
            wait_time = self.min_interval - elapsed

            if wait_time > 0:
                self.logger.debug(f"🚦 限流等待: {wait_time:.2f}s")
                await asyncio.sleep(wait_time)

            # 更新最后请求时间
            self.last_request_time = time.monotonic()