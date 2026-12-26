#!/usr/bin/env python3
"""Verify the running local Compose stack, including a deliberate duplicate."""
import argparse
import json
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def compose(*args, stdin=None):
    return subprocess.run(
        ["docker", "compose", *args],
        cwd=ROOT,
        input=stdin,
        text=True,
        capture_output=True,
        check=True,
        timeout=60
    ).stdout.strip()


def sql(query):
    return compose(
        "exec", "-T", "postgres", "sh", "-c",
        'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "$1"',
        "sh", query
    )


def http(base, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(
        base + path,
        data=data,
        headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(request, timeout=25) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def wait_for(predicate, description, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except (urllib.error.URLError, subprocess.CalledProcessError, TimeoutError):
            pass
        time.sleep(2)
    raise RuntimeError(f"Timeout: {description}")


def group_offsets(group):
    output = compose(
        "exec", "-T", "kafka",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server", "kafka:9092",
        "--describe", "--group", group
    )
    rows = [r.split() for r in output.splitlines()]
    rows = [r for r in rows if len(r) >= 6 and r[0] == group and r[1] == "orders.created"]
    if len(rows) != 6:
        return None
    total_end = total_lag = 0
    for row in rows:
        current, end, lag = row[3:6]
        if not end.isdigit():
            return None
        if current == "-" and end == "0":
            # No records have ever existed in this partition.
            continue
        if not current.isdigit() or not lag.isdigit():
            return None
        total_end += int(end)
        total_lag += int(lag)
    return total_end, total_lag


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8080")
    parser.add_argument("--group", default="ledger-workers")
    args = parser.parse_args()
    base = args.url.rstrip("/")
    wait_for(lambda: http(base, "/actuator/health")[0] == 200, "producer health")

    for body in [{"customerId": "", "amount": 10}, {"customerId": "test", "amount": -1}]:
        status, _ = http(base, "/orders", body)
        assert status == 400, f"Expected HTTP 400, got {status}"
    print("OK: invalid orders rejected")

    customer = "smoke-" + uuid.uuid4().hex[:12]
    events = []
    for amount in (10.25, 30, 99.99):
        status, event = http(base, "/orders", {"customerId": customer, "amount": amount})
        assert status == 201, f"Expected HTTP 201, got {status}: {event}"
        uuid.UUID(event["orderId"])
        assert event["customerId"] == customer
        events.append(event)
    ids = ", ".join("'" + str(uuid.UUID(e["orderId"])) + "'" for e in events)
    condition = f"order_id IN ({ids})"
    assert sql(f"SELECT count(*) FROM orders WHERE {condition}") == "3"
    wait_for(
        lambda: sql(f"SELECT count(*) FROM ledger_entries WHERE {condition}") == "3",
        "all three orders processed"
    )
    print("OK: three orders persisted and three ledger entries processed")

    def snapshot():
        return sql(f"""SELECT order_id, worker_id, processed_at, kafka_partition, kafka_offset
                       FROM ledger_entries WHERE {condition} ORDER BY order_id""")

    def drained():
        offsets = group_offsets(args.group)
        return offsets if offsets and offsets[1] == 0 else None

    before = wait_for(drained, "consumer group lag reaches zero")
    initial_rows = snapshot()

    duplicate = events[0]
    compose(
        "exec", "-T", "kafka", "/opt/kafka/bin/kafka-console-producer.sh",
        "--bootstrap-server", "kafka:9092", "--topic", "orders.created",
        "--property", "parse.key=true", "--property", "key.separator=|",
        stdin=customer + "|" + json.dumps(duplicate) + "\n"
    )

    def replay_consumed():
        after = drained()
        return after if after and after[0] > before[0] else None

    wait_for(replay_consumed, "duplicate consumed and offset committed")
    assert snapshot() == initial_rows, "A duplicate changed existing ledger entries"
    assert sql(f"SELECT count(*) FROM ledger_entries WHERE {condition}") == "3"
    print("OK: duplicated Kafka event consumed without changing the ledger")
    print("PASS — order IDs:", ", ".join(e["orderId"] for e in events))


if __name__ == "__main__":
    try:
        main()
    except subprocess.CalledProcessError as error:
        raise SystemExit(error.stderr or str(error)) from error
