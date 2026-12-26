#!/usr/bin/env python3
"""Measure the TP's local Kubernetes Kafka consumer group (Python standard library)."""
import argparse
import concurrent.futures
import csv
import datetime as dt
import json
import math
from pathlib import Path
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

GROUP, TOPIC, PARTITIONS = "ledger-workers", "orders.created", 6
ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RESULTS = ROOT / "docs/results/step_2/part_3"


def murmur2(data: bytes) -> int:
    """Kafka's default keyed partitioning hash, interpreted as unsigned 32-bit."""
    mask, m = 0xffffffff, 0x5bd1e995
    h = (0x9747b28c ^ len(data)) & mask
    i = 0
    while i + 4 <= len(data):
        k = int.from_bytes(data[i:i + 4], "little")
        k = (k * m) & mask
        k ^= k >> 24
        k = (k * m) & mask
        h = ((h * m) ^ k) & mask
        i += 4
    tail = data[i:]
    if tail:
        h ^= int.from_bytes(tail, "little")
        h = (h * m) & mask
    h ^= h >> 13
    h = (h * m) & mask
    return (h ^ (h >> 15)) & mask


def keys_for(prefix):
    # 6 different keys per partition, then a round-robin stream over partitions.
    buckets = [[] for _ in range(PARTITIONS)]
    i = 0
    while any(len(b) < 6 for b in buckets):
        key = f"{prefix}{i:04d}"
        p = (murmur2(key.encode()) & 0x7fffffff) % PARTITIONS
        if len(buckets[p]) < 6:
            buckets[p].append(key)
        i += 1
    return [buckets[p][k] for k in range(6) for p in range(PARTITIONS)]


def parse_offsets(output):
    """Return all six partition rows; an absent committed offset is not silently zero."""
    rows = {}
    for line in output.splitlines():
        p = line.split()
        if len(p) < 6 or p[:2] != [GROUP, TOPIC] or not p[2].isdigit():
            continue
        partition = int(p[2])
        if partition in rows or not p[4].isdigit():
            raise ValueError("Invalid/duplicate partition row")
        current = int(p[3]) if p[3].isdigit() else None
        end = int(p[4])
        lag = int(p[5]) if p[5].isdigit() else None
        member = p[6] if len(p) > 6 and p[6] != "-" else None
        rows[partition] = (current, end, lag, member)
    if set(rows) != set(range(PARTITIONS)):
        raise ValueError("Kafka did not return all six partitions (possibly rebalancing)")
    return rows


def parse_members(output):
    members = []
    for line in output.splitlines():
        p = line.split()
        if p and p[0] == GROUP:
            p = p[1:]
        if len(p) >= 4 and p[3].isdigit() and p[0] != "CONSUMER-ID":
            members.append((p[0], int(p[3])))
    return members


def totals(rows, baseline=None):
    """Only estimate a missing commit as zero for a partition known initially empty."""
    current, ends, lags, estimated = 0, 0, [], 0
    for p in range(PARTITIONS):
        c, end, reported, _ = rows[p]
        if c is None:
            initially_empty = baseline is not None and baseline[p][1] == 0
            if end != 0 and not initially_empty:
                raise ValueError(f"Partition {p}: missing commit on nonempty partition")
            c = 0
            estimated += int(end > 0)
        if c > end:
            raise ValueError("Committed offset exceeds log end")
        if reported is not None and reported != end - c:
            raise ValueError("Inconsistent Kafka offset snapshot")
        current += c
        ends += end
        lags.append(end - c)
    return current, ends, lags, estimated


class Cluster:
    def __init__(self, context):
        self.base = ["kubectl", "--context", context, "-n", "event-scale-tp"]

    def run(self, *args, timeout=45):
        result = subprocess.run(
            self.base + list(args),
            text=True,
            capture_output=True,
            timeout=timeout
        )
        if result.returncode:
            raise RuntimeError(f"kubectl {' '.join(args[:4])}: {result.stderr.strip()[:500]}")
        return result.stdout.strip()

    def kafka(self, *args):
        return self.run(
            "exec", "kafka-0", "-c", "kafka", "--", "env",
            "KAFKA_HEAP_OPTS=-Xms32m -Xmx192m",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server", "kafka:9092",
            "--describe", "--group", GROUP,
            *args
        )

    def members(self):
        raw = self.kafka("--members", "--verbose")
        return parse_members(raw), raw

    def deployment(self):
        d = json.loads(self.run("get", "deployment", "ledger-worker", "-o", "json"))
        return d["spec"]["replicas"], d.get("status", {}).get("readyReplicas", 0)

    def scale(self, n, wait=True):
        self.run("scale", "deployment/ledger-worker", f"--replicas={n}")
        if wait:
            self.run(
                "rollout", "status", "deployment/ledger-worker",
                "--timeout=300s", timeout=320
            )

    def sql(self, query):
        return self.run(
            "exec", "postgres-0", "--", "sh", "-c",
            'psql -v ON_ERROR_STOP=1 -At -F "|" -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "$1"',
            "sh", query
        )

    def preflight(self, autoscale):
        cm = json.loads(self.run("get", "configmap", "app-config", "-o", "json"))["data"]
        if (
            cm.get("KAFKA_TOPIC"),
            cm.get("KAFKA_GROUP_ID"),
            cm.get("WORKER_DELAY_MS")
        ) != (TOPIC, GROUP, "150"):
            raise RuntimeError("Expected orders.created, ledger-workers and WORKER_DELAY_MS=150")
        hpas = json.loads(self.run("get", "hpa", "-o", "json"))["items"]
        has_hpa = any(h["spec"]["scaleTargetRef"]["name"] == "ledger-worker" for h in hpas)
        if has_hpa != autoscale:
            raise RuntimeError("Autoscale requires an HPA; manual tests require no HPA on ledger-worker")

    def wait_idle(self, n, timeout=600):
        deadline = time.monotonic() + timeout
        error = "waiting for stable assignment / empty backlog"
        while time.monotonic() < deadline:
            try:
                members, raw = self.members()
                offsets_raw = self.kafka("--offsets")
                rows = parse_offsets(offsets_raw)
                c, end, _, _ = totals(rows)
                if (
                    len(members) == n
                    and sum(count for _, count in members) == PARTITIONS
                    and self.deployment() == (n, n)
                    and c == end
                ):
                    return rows, raw
            except (ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                error = str(exc)
            time.sleep(3)
        raise RuntimeError(f"Preflight/drain timed out: {error}")


def validate_url(url):
    u = urllib.parse.urlsplit(url)
    if (
        u.scheme != "http"
        or u.hostname not in ("localhost", "127.0.0.1", "::1")
        or u.path not in ("", "/")
        or u.username
        or u.query
        or u.fragment
    ):
        raise ValueError("Use a local HTTP port-forward only (e.g. http://127.0.0.1:8080)")
    return url.rstrip("/")


class Load:
    def __init__(
        self,
        url,
        keys,
        count,
        parallelism,
        rate
    ):
        self.url, self.keys, self.count = url, keys, count
        self.parallelism, self.rate = parallelism, rate
        self.lock = threading.Lock()
        self.stop, self.done = threading.Event(), threading.Event()
        self.submitted, self.accepted, self.errors = 0, 0, []
        self.end = None
        self.thread = threading.Thread(target=self.run, name="load-generator")

    def send(self, i):
        with self.lock:
            self.submitted += 1
        data = json.dumps({"customerId": self.keys[i % len(self.keys)], "amount": 10.25}).encode()
        request = urllib.request.Request(
            self.url + "/orders",
            data=data,
            headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                if response.status != 201:
                    raise RuntimeError(f"HTTP {response.status}")
                event = json.loads(response.read())
                uuid.UUID(event["orderId"])
                if event["customerId"] != self.keys[i % len(self.keys)]:
                    raise RuntimeError("Unexpected customerId in response")
            with self.lock:
                self.accepted += 1
        except Exception as exc:
            with self.lock:
                self.errors.append(f"request {i+1}: {str(exc)[:180]}")
            # Never retry automatically: a failed HTTP response can have persisted an order.
            self.stop.set()

    def run(self):
        start = time.monotonic()
        try:
            with concurrent.futures.ThreadPoolExecutor(max_workers=self.parallelism) as pool:
                pending = set()
                for i in range(self.count):
                    if self.stop.is_set():
                        break
                    if self.rate and self.stop.wait(max(0, start + i / self.rate - time.monotonic())):
                        break
                    while len(pending) >= 2 * self.parallelism and not self.stop.is_set():
                        _, pending = concurrent.futures.wait(
                            pending,
                            timeout=0.1,
                            return_when=concurrent.futures.FIRST_COMPLETED
                        )
                    if self.stop.is_set():
                        break
                    pending.add(pool.submit(self.send, i))
                    pending = {f for f in pending if not f.done()}
        except Exception as exc:
            with self.lock:
                self.errors.append(f"load generator: {exc}")
        finally:
            self.end = time.monotonic()
            self.done.set()

    def counters(self):
        with self.lock:
            return self.submitted, self.accepted, list(self.errors)


def csv_row(elapsed, phase, load, rows, baseline, replicas):
    c, e, lags, estimated = totals(rows, baseline)
    bc, be, _, _ = totals(baseline)
    if c < bc or e < be:
        raise ValueError("Offsets decreased during run: topic/group reset or retention")
    submitted, accepted, _ = load.counters()
    return dict(
        elapsed_s=round(elapsed, 3),
        phase=phase,
        submitted=submitted,
        acknowledged=accepted,
        published=e - be,
        committed=c - bc,
        lag=sum(lags),
        assigned_consumers=len({r[3] for r in rows.values() if r[3]}),
        desired_replicas=replicas[0],
        ready_replicas=replicas[1],
        estimated_partitions=estimated,
        **{f"lag_p{p}": l for p, l in enumerate(lags)}
    )


def summarize(samples, count, send_seconds):
    final = samples[-1]
    finished = final["elapsed_s"]
    full = next(
        (
            r for r in samples
            if r["published"] == count
            and r["elapsed_s"] >= send_seconds
            and r["lag"] > 0
        ),
        None
    )
    drain_rate = None
    if full and finished > full["elapsed_s"]:
        drain_rate = round(
            (final["committed"] - full["committed"]) /
            (finished - full["elapsed_s"]),
            2
        )
    return dict(
        count=count,
        send_seconds=round(send_seconds, 2),
        input_rate=round(count / max(send_seconds, .001), 2),
        peak_lag=max(r["lag"] for r in samples),
        total_seconds=round(finished, 2),
        drain_seconds=round(max(0, finished - send_seconds), 2),
        effective_rate=round(count / max(finished, .001), 2),
        drain_rate=drain_rate,
        max_assigned_consumers=max(r["assigned_consumers"] for r in samples),
        max_ready_replicas=max(r["ready_replicas"] for r in samples)
    )


def experiment(args):
    cluster = Cluster(args.context)
    url = validate_url(args.url)
    with urllib.request.urlopen(url + "/actuator/health", timeout=10) as r:
        if r.status != 200 or json.loads(r.read()).get("status") != "UP":
            raise RuntimeError("Producer health is not UP")
    autoscale = args.mode == "autoscale"
    n = (
        args.replicas if args.mode == "burst"
        else (args.from_replicas if args.mode == "scale-down" else 1)
    )
    rate = args.rate if args.mode == "scale-down" else None
    count = round(rate * args.duration) if rate else args.count
    if not 1 <= count <= 10000:
        raise ValueError("Use between 1 and 10000 orders per run")
    if args.mode == "scale-down" and not 0 < args.scale_after < args.duration:
        raise ValueError("scale-after must be within the load duration")
    cluster.preflight(autoscale)
    if not autoscale:
        cluster.scale(n)
    print(f"Waiting for {n} consumers, six assigned partitions and lag=0 ...", flush=True)
    baseline, members_before = cluster.wait_idle(n)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    suffix = uuid.uuid4().hex[:6]
    label = f"burst-r{n}" if args.mode == "burst" else args.mode
    run_name = f"{label}-{stamp}-{suffix}"
    folder = Path(args.output_dir) / run_name
    folder.mkdir(parents=True, exist_ok=False)
    prefix = f"bench-{suffix}-{stamp.lower()}-"
    (folder / "members-before.txt").write_text(members_before + "\n")
    (folder / "pods-before.txt").write_text(cluster.run("get", "pods", "-l", "app=ledger-worker", "-o", "wide") + "\n")
    print(f"\nRUN {run_name} | {count} orders | {n} initial replicas | prefix={prefix}")
    print(members_before, flush=True)

    load = Load(url, keys_for(prefix), count, args.parallelism, rate)
    samples, raw_final, scale_time = [], "", None
    start = time.monotonic()
    load.thread.start()
    try:
        # Keep the initial baseline as a real pre-load observation.
        initial = csv_row(0, "baseline", load, baseline, baseline, (n, n))
        initial["submitted"] = initial["acknowledged"] = 0
        samples.append(initial)
        with (folder / "lag.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(initial))
            writer.writeheader()
            writer.writerow(initial)
            f.flush()
            print(" seconds | phase          | HTTP 201 | published | committed | lag | ready/desired", flush=True)
            next_poll = start
            while time.monotonic() - start < args.timeout:
                elapsed = time.monotonic() - start
                if (
                    args.mode == "scale-down"
                    and scale_time is None
                    and elapsed >= args.scale_after
                ):
                    cluster.scale(1, wait=False)
                    scale_time = time.monotonic() - start
                    print(f"=== SCALE-DOWN {n} -> 1 at {scale_time:.1f} s ===", flush=True)
                if time.monotonic() < next_poll:
                    time.sleep(max(0, min(.25, next_poll - time.monotonic())))
                    continue
                try:
                    raw = cluster.kafka("--offsets")
                    rows = parse_offsets(raw)
                    replicas = cluster.deployment()
                    elapsed = time.monotonic() - start
                    phase = (
                        "drain" if load.done.is_set() else (
                            "before-scale" if args.mode == "scale-down" and scale_time is None
                            else "after-scale" if args.mode == "scale-down" else "load"
                        )
                    )
                    sample = csv_row(elapsed, phase, load, rows, baseline, replicas)
                    samples.append(sample)
                    writer.writerow(sample)
                    f.flush()
                    raw_final = raw
                    print(
                        f'{elapsed:8.1f} | {phase:14} | {sample["acknowledged"]:8} | '
                        f'{sample["published"]:9} | {sample["committed"]:9} | {sample["lag"]:4} | '
                        f'{replicas[1]}/{replicas[0]}',
                        flush=True
                    )
                except (ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                    print(f"Sample unavailable (will retry): {exc}", flush=True)
                    next_poll = time.monotonic() + args.interval
                    continue
                _, accepted, errors = load.counters()
                if errors and load.done.is_set():
                    raise RuntimeError(f"{len(errors)} HTTP/generator errors; no automatic retry: {errors[:3]}")
                if load.done.is_set() and accepted == count:
                    if sample["published"] > count or sample["committed"] > count:
                        raise RuntimeError("Unexpected extra messages: run without other traffic")
                    if sample["published"] == sample["committed"] == count and sample["lag"] == 0:
                        break
                next_poll = time.monotonic() + args.interval
            else:
                raise RuntimeError("Measurement timeout before full drain")
        load.thread.join()
        assert load.end is not None
        (folder / "offsets-final.txt").write_text(raw_final + "\n")
        # No SQL data is deleted; the unique customer prefix isolates this run.
        where = "customer_id LIKE '" + prefix + "%'"
        counts = cluster.sql(
            f"SELECT (SELECT count(*) FROM orders WHERE {where}), "
            f"(SELECT count(*) FROM ledger_entries WHERE {where})"
        ).split("|")
        by_worker = cluster.sql(
            f"SELECT worker_id, count(*) FROM ledger_entries WHERE {where} GROUP BY worker_id ORDER BY worker_id"
        )
        by_partition = cluster.sql(
            f"SELECT kafka_partition, count(*) FROM ledger_entries WHERE {where} GROUP BY kafka_partition ORDER BY kafka_partition"
        )
        (folder / "workers.txt").write_text(by_worker + "\n")
        (folder / "partitions.txt").write_text(by_partition + "\n")
        if counts != [str(count), str(count)]:
            raise RuntimeError(f"SQL counts mismatch: {counts}; expected {count}|{count}")
        final_n = 1 if args.mode in ("scale-down", "autoscale") else n
        if autoscale:
            print("Waiting for KEDA to scale back to one replica (up to 300 s) ...", flush=True)
        _, members_after = cluster.wait_idle(final_n, timeout=300)
        (folder / "members-after.txt").write_text(members_after + "\n")
        (folder / "pods-after.txt").write_text(cluster.run("get", "pods", "-l", "app=ledger-worker", "-o", "wide") + "\n")
        metrics = summarize(samples, count, load.end - start)
        summary = dict(
            status="pass",
            mode=args.mode,
            run=run_name,
            initial_replicas=n,
            final_replicas=final_n,
            customer_prefix=prefix,
            workers=by_worker,
            partitions=by_partition,
            scale_down_at_s=None if scale_time is None else round(scale_time, 2),
            target_input_rate=rate,
            **metrics
        )
        if args.mode == "scale-down":
            before = [r["lag"] for r in samples if r["phase"] in ("baseline", "before-scale")]
            after = [
                r["lag"] for r in samples
                if r["phase"] == "after-scale"
                and r["ready_replicas"] == r["desired_replicas"] == 1
            ]
            summary["peak_lag_before_scale"] = max(before)
            summary["peak_lag_after_scale_while_sending_one_ready"] = max(after, default=None)
        (folder / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        print("\n=== PASS ===")
        print(f"Orders / ledger entries: {counts[0]} / {counts[1]}")
        for key in [
            "send_seconds", "input_rate", "peak_lag", "total_seconds",
            "drain_seconds", "effective_rate", "drain_rate",
            "max_assigned_consumers", "max_ready_replicas"
        ]:
            print(f"{key}: {summary[key]}")
        if args.mode == "scale-down":
            for key in (
                "scale_down_at_s",
                "peak_lag_before_scale",
                "peak_lag_after_scale_while_sending_one_ready"
            ):
                print(f"{key}: {summary[key]}")
        print("\nRows per worker (worker_id | count):\n" + by_worker)
        print("\nRows per partition (partition | count):\n" + by_partition)
        print("\nFinal group membership:\n" + members_after)
        print(f"\nResults: {folder}")
    except BaseException as exc:
        load.stop.set()
        load.thread.join()
        _, accepted, errors = load.counters()
        (folder / "failure.json").write_text(
            json.dumps(
                dict(
                    status="failed",
                    error=str(exc),
                    acknowledged=accepted,
                    http_errors=errors
                ),
                indent=2
            ) + "\n"
        )
        print(f"Partial results (not a valid measurement): {folder}", flush=True)
        raise


def report(args):
    folder = Path(args.output_dir)
    runs = [json.loads(p.read_text()) for p in sorted(folder.glob("*/summary.json"))]
    runs = [r for r in runs if r["status"] == "pass"]
    if not runs:
        raise RuntimeError("No successful measurements in " + str(folder))
    header = "| Scenario | Replicas (start/end) | Orders | Input (s) | Input msg/s | Peak lag | Total (s) | Drain (s) | Effective msg/s | Drain msg/s | Active consumers (max) |"
    lines = [header, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for r in sorted(runs, key=lambda x: (x["mode"], x["initial_replicas"], x["run"])):
        lines.append(
            f'| [{r["run"]}]({r["run"]}/summary.json) | {r["initial_replicas"]}/{r["final_replicas"]} | '
            f'{r["count"]} | {r["send_seconds"]} | {r["input_rate"]} | {r["peak_lag"]} | {r["total_seconds"]} | '
            f'{r["drain_seconds"]} | {r["effective_rate"]} | {r["drain_rate"] if r["drain_rate"] is not None else "n/a"} | {r["max_assigned_consumers"]} |'
        )
    result = "# Measured benchmark results\n\n" + "\n".join(lines) + "\n"
    (folder / "comparison.md").write_text(result)
    print(result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--context", default="minikube")
    common.add_argument("--url", default="http://127.0.0.1:8080")
    common.add_argument("--parallelism", type=int, default=16)
    common.add_argument("--interval", type=float, default=5)
    common.add_argument("--timeout", type=float, default=1200)
    common.add_argument("--output-dir", type=Path, default=DEFAULT_RESULTS)
    sub = parser.add_subparsers(dest="mode", required=True)
    burst = sub.add_parser("burst", parents=[common])
    burst.add_argument("--replicas", type=int, choices=[1, 3, 6, 8], required=True)
    burst.add_argument("--count", type=int, default=1800)
    down = sub.add_parser("scale-down", parents=[common])
    down.add_argument("--from-replicas", type=int, choices=[6, 8], default=8)
    down.add_argument("--rate", type=float, default=20)
    down.add_argument("--duration", type=float, default=90)
    down.add_argument("--scale-after", type=float, default=30)
    auto = sub.add_parser("autoscale", parents=[common])
    auto.add_argument("--count", type=int, default=1800)
    compare = sub.add_parser("report")
    compare.add_argument("--output-dir", type=Path, default=DEFAULT_RESULTS)
    args = parser.parse_args()
    if args.mode == "report":
        report(args)
    else:
        if not 1 <= args.parallelism <= 64 or not 1 <= args.interval <= 60 or args.timeout <= 0:
            parser.error("Invalid parallelism, interval or timeout")
        if args.mode == "scale-down" and not (
            math.isfinite(args.rate)
            and 0 < args.rate <= 100
            and args.duration > 0
        ):
            parser.error("Invalid rate/duration")
        experiment(args)


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError, OSError, subprocess.TimeoutExpired, urllib.error.URLError) as exc:
        raise SystemExit(f"ERROR: {exc}") from exc
