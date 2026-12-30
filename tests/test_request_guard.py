import unittest
from utils.request_guard import RequestLimiter


class RequestLimiterTests(unittest.TestCase):
    def test_independent_windows(self):
        time = [0]
        limiter = RequestLimiter(clock=lambda: time[0])
        self.assertTrue(limiter.allow("client-a", 2))
        self.assertTrue(limiter.allow("client-a", 2))
        self.assertFalse(limiter.allow("client-a", 2))
        self.assertTrue(limiter.allow("client-b", 2))
        time[0] = 60
        self.assertTrue(limiter.allow("client-a", 2))

    def test_capacity(self):
        limiter = RequestLimiter(clock=lambda: 0, capacity=2)
        for key in ("a", "b", "c"):
            self.assertTrue(limiter.allow(key, 1))
        self.assertTrue(limiter.allow("a", 1))
