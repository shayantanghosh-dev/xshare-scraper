"""Bounded process-local fixed-window limiter for the operational HTTP API."""
from collections import OrderedDict
from threading import Lock
from time import monotonic


class RequestLimiter:
    def __init__(self, clock=monotonic, capacity=2048):
        self._clock = clock
        self._capacity = capacity
        self._windows = OrderedDict()
        self._lock = Lock()

    def allow(self, key, maximum=30, seconds=60):
        now = self._clock()
        with self._lock:
            start, count = self._windows.get(key, (now, 0))
            if now - start >= seconds:
                start, count = now, 0
            if count >= maximum:
                return False
            self._windows[key] = (start, count + 1)
            self._windows.move_to_end(key)
            if len(self._windows) > self._capacity:
                self._windows.popitem(last=False)
            return True
