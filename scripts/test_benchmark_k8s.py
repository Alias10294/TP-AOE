"""Offline unit tests for the benchmark parser and measurements."""
import unittest
from benchmark_k8s import (
    GROUP,
    TOPIC,
    keys_for,
    murmur2,
    parse_members,
    parse_offsets,
    totals,
    summarize,
    validate_url
)


class BenchmarkTest(unittest.TestCase):
    def test_hash_and_balanced_keys(self):
        self.assertEqual(murmur2(b""), 275646681)
        keys = keys_for("bench-test-")
        self.assertEqual(len(set(keys)), 36)
        self.assertEqual(
            [(murmur2(k.encode()) & 0x7fffffff) % 6 for k in keys],
            list(range(6)) * 6
        )

    def test_offsets(self):
        text = f"""
GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG CONSUMER-ID HOST CLIENT-ID
{GROUP} {TOPIC} 5 - 0 - consumer-1 /10.0.0.1 client
{GROUP} {TOPIC} 3 - 0 - consumer-1 /10.0.0.1 client
{GROUP} {TOPIC} 4 1 4 3 consumer-1 /10.0.0.1 client
{GROUP} {TOPIC} 1 - 0 - consumer-1 /10.0.0.1 client
{GROUP} {TOPIC} 2 2 6 4 consumer-1 /10.0.0.1 client
{GROUP} {TOPIC} 0 - 0 - consumer-1 /10.0.0.1 client
"""
        rows = parse_offsets(text)
        self.assertEqual(totals(rows), (3, 10, [0, 0, 4, 0, 3, 0], 0))
        changed = dict(rows)
        changed[0] = (None, 5, None, "consumer-1")
        self.assertEqual(totals(changed, rows), (3, 15, [5, 0, 4, 0, 3, 0], 1))
        with self.assertRaises(ValueError):
            totals(changed)
        with self.assertRaises(ValueError):
            parse_offsets(text.replace(f"{GROUP} {TOPIC} 0 ", "bad row "))

    def test_members_including_idle(self):
        raw = f"""
GROUP CONSUMER-ID HOST CLIENT-ID #PARTITIONS ASSIGNMENT
{GROUP} worker-a /10.0.0.1 client-a 1 orders.created(0)
{GROUP} worker-b /10.0.0.2 client-b 0 -
worker-c /10.0.0.3 client-c 1 orders.created(1)
"""
        self.assertEqual(parse_members(raw), [("worker-a", 1), ("worker-b", 0), ("worker-c", 1)])

    def test_summary(self):
        samples = [
            dict(
                elapsed_s=0, published=0, committed=0, lag=0,
                assigned_consumers=1, ready_replicas=1
            ),
            dict(
                elapsed_s=5, published=100, committed=20, lag=80,
                assigned_consumers=1, ready_replicas=1
            ),
            dict(
                elapsed_s=15, published=100, committed=100, lag=0,
                assigned_consumers=1, ready_replicas=1
            ),
        ]
        s = summarize(samples, 100, 4)
        self.assertEqual(s["peak_lag"], 80)
        self.assertEqual(s["drain_seconds"], 11)
        self.assertEqual(s["drain_rate"], 8)
        self.assertEqual(s["effective_rate"], 6.67)

    def test_local_only(self):
        self.assertEqual(validate_url("http://127.0.0.1:8080/"), "http://127.0.0.1:8080")
        with self.assertRaises(ValueError):
            validate_url("https://example.com")


if __name__ == "__main__":
    unittest.main()
