"""Independently validate benchmark client, ledger, and provider evidence.

Inputs are directory-relative to the plan. DynamoDB JSON export rows use the
native Item attribute format. Stub receipt files and native DynamoDB exports
should be taken from a dedicated run ledger after admission is fenced.
"""
from collections import Counter
import gzip
import json
import math
from pathlib import Path
import sqlite3
import sys
import tempfile


def require(condition, message):
    if not condition:
        raise ValueError(message)


def input_lines(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf8") as stream:
        for line in stream:
            yield json.loads(line)


def ingest_ledger(connection, files, directory):
    with connection:
        for source in files:
            for entry in input_lines(directory / source):
                item = entry["Item"]
                key, obj = item["pk"]["S"], json.loads(item["value"]["S"])
                fields = key.split("#")
                if fields[0] != "TENANT":
                    continue
                tenant = fields[1]
                if fields[2] == "ATTEMPT":
                    cost = obj["cost"]
                    require(not obj.get("mismatch") and cost["state"] != "breach", f"bound breach {key}")
                    require(obj["provider"] == "stub", f"mixed provider {key}")
                    charge = cost.get("amount", 0)
                    hold = obj["quote"]["maximum"] if cost["state"] == "held" else 0
                    require(0 <= charge <= obj["quote"]["maximum"], f"charge exceeded held amount {key}")
                    connection.execute("insert into attempt values (?,?,?,?,?,?,?,?,?,?)",
                                       (obj["id"], tenant, obj["lane"], obj["period"], obj["request"],
                                        charge, hold, int(obj["slot_held"]), cost["state"], obj.get("dispatch_at")))
                elif fields[2] == "REQ" and obj.get("canonical"):
                    connection.execute("insert into canonical values (?,?)", (obj["id"], obj["canonical"]["attempt_id"]))
                elif fields[2] == "LANE":
                    lane = int(fields[3])
                    if len(fields) == 4:
                        connection.execute("insert into lane values (?,?,?,?)",
                                           (tenant, lane, obj["limits"]["slots"], obj["active_slots"]))
                        for period, balance in obj["periods"].items():
                            connection.execute("insert into balance values (?,?,?,?,?,?,?)",
                                               (tenant, lane, int(period), balance["available"], balance["held"],
                                                balance["settled"], balance["overage"]))
                    elif fields[4] == "PERIOD":
                        connection.execute("insert into balance values (?,?,?,?,?,?,?)",
                                           (tenant, lane, int(fields[5]), obj["available"], obj["held"], obj["settled"], obj["overage"]))


def check_ledger(connection, ceilings):
    missing_balance = connection.execute("""
        select count(*) from attempt a left join balance b using(tenant,lane,period)
        where b.tenant is null and (a.charge > 0 or a.hold > 0)
    """).fetchone()[0]
    require(missing_balance == 0, "attempt has no live or archived balance")
    for tenant, period, available, held, settled in connection.execute(
        "select tenant,period,sum(available),sum(held),sum(settled) from balance group by tenant,period"):
        require(tenant in ceilings and all(value >= 0 for value in [available, held, settled])
                and available + held + settled <= ceilings[tenant]["budget_units"], f"funding breach for {tenant} {period}")
    for tenant, avail_slots, active_slots in connection.execute(
        "select tenant,sum(slots),sum(active) from lane group by tenant"):
        require(tenant in ceilings and 0 <= active_slots <= avail_slots <= ceilings[tenant]["slots"], f"slot breach for {tenant}")
    require(not connection.execute("""
        select 1 from balance b left join (
          select tenant,lane,period,sum(charge) charge,sum(hold) hold from attempt group by tenant,lane,period
        ) a using(tenant,lane,period)
        where b.settled != coalesce(a.charge,0) or b.held != coalesce(a.hold,0) or b.overage != 0 limit 1
    """).fetchone(), "ledger counters disagree with physical attempts")
    require(not connection.execute("""
        select 1 from lane l left join (
          select tenant,lane,sum(slot) occupied from attempt group by tenant,lane
        ) a using(tenant,lane) where l.active != coalesce(a.occupied,0) limit 1
    """).fetchone(), "slot counters disagree with attempt dispositions")
    require(not connection.execute("""
        select 1 from receipt r left join attempt a using(id) where a.dispatch_at is null limit 1
    """).fetchone(), "stub sent without matching funded dispatch")
    require(not connection.execute("""
        select 1 from attempt a left join receipt r using(id)
        where (a.state = 'charged' or a.dispatch_at is not null) and r.id is null limit 1
    """).fetchone(), "clean run has an unproven dispatch or charge")


def evidence_rows(connection, run, root):
    for journal in run["journals"]:
        with (root / journal).open(encoding="utf8") as receipt_file, connection:
            connection.executemany("insert into receipt values (?)", ((line.strip(),) for line in receipt_file if line.strip()))
    ingest_ledger(connection, run["ledger"], root)
    check_ledger(connection, run["ceilings"])


def results(connection, campaign, run, root):
    start = run["steady_start_unix_ms"]
    duration = run["steady_seconds"]
    expected = duration * run["offered_per_second"]
    require(start % 1000 == 0 and duration % 60 == 0, "use aligned whole-minute steady windows")
    buckets = Counter()
    latency = Counter()
    statuses = Counter()
    lag = Counter()
    for path in run["samples"]:
        with connection:
            for sample in input_lines(root / path):
                if not sample["steady"]:
                    continue
                scheduled = sample["scheduled_unix_ms"]
                require(start <= scheduled < start + duration * 1000, "send fell outside the steady window")
                status = sample["status"]
                statuses[status] += 1
                lag[sample["scheduling_lag_ms"]] += 1
                if status != 200 or sample["end_to_end_ms"] > campaign["deadline_ms"]:
                    continue
                canonical = connection.execute("""
                    select c.attempt from canonical c join attempt a on c.attempt=a.id and c.request=a.request
                      join receipt r on r.id=a.id where c.request=? and a.state='charged' and a.slot=0
                """, (sample.get("request_id"),)).fetchone()
                require(canonical and canonical[0] == sample.get("attempt_id"), "successful response missing durable canonical proof")
                connection.execute("insert into counted values (?)", (sample["request_id"],))
                buckets[(scheduled - start) // 60_000] += 1
                latency[sample["end_to_end_ms"]] += 1
    require(sum(statuses.values()) == expected, "scheduled traffic count differs from offered manifest")
    require(not statuses[0], "generator failed to issue all scheduled arrivals")
    require(hist_percentile(lag, 0.99) <= campaign["max_generator_lag_ms"], "generator scheduling lag exceeded limit")
    observed = min(buckets[minute] / 60 for minute in range(duration // 60))
    p99 = hist_percentile(latency, 0.99)
    unexpected = sum(count for status, count in statuses.items() if status not in (200, 429)) / expected
    require(observed >= campaign["target_per_second"] and p99 <= campaign["p99_ms"] and unexpected <= 0.001,
            f"rate or SLO missed: minimum minute {observed}/s, p99 {p99} ms, unexpected {unexpected:.3%}")
    return {"qualified": sum(buckets.values()), "min_minute_per_second": observed, "p99_ms": p99,
            "generator_lag_p99_ms": hist_percentile(lag, 0.99), "unexpected_fraction": unexpected}


def hist_percentile(counts, quantile):
    rank = max(1, math.ceil(sum(counts.values()) * quantile))
    for value in sorted(counts):
        rank -= counts[value]
        if rank <= 0:
            return value
    return math.inf


def verify(path):
    campaign = json.loads(path.read_text())
    require(campaign["provider"] == "stub", "only stub campaigns qualify here")
    require(len(campaign["steady_runs"]) >= 3, "three passing steady windows required")
    require(campaign["p99_ms"] <= 100, "clean gateway target is at most 100 ms p99")
    approved = campaign["approved_spend"]
    require(approved > 0 and 0 <= campaign["forecast_spend"] <= approved, "forecast exceeds approved spend")
    require(campaign["soak"]["steady_seconds"] >= 7200, "two-hour soak required")
    output = []
    for run in [*campaign["steady_runs"], campaign["soak"]]:
        require(run["steady_seconds"] >= 1800 and run["warmup_seconds"] >= 600, "steady or warm-up evidence too short")
        require(run["backlog_end"] <= run["backlog_start"] and run["unresolved_end"] <= run["unresolved_start"],
                "growing completion backlog or unresolved holds")
        with tempfile.TemporaryDirectory(dir=campaign.get("scratch")) as temporary:
            connection = sqlite3.connect(Path(temporary) / "proof.sqlite")
            try:
                connection.executescript("""
                create table receipt(id text primary key);
                create table attempt(id text primary key, tenant text,lane int,period int,request text,charge int,
                    hold int,slot int,state text,dispatch_at int);
                create table canonical(request text primary key, attempt text);
                create table balance(tenant text,lane int,period int,available int,held int,settled int,overage int,
                    primary key(tenant,lane,period));
                create table lane(tenant text,lane int,slots int,active int,primary key(tenant,lane));
                create table counted(request text primary key);
                """)
                evidence_rows(connection, run, path.parent)
                output.append(results(connection, campaign, run, path.parent))
            finally:
                connection.close()
    print(json.dumps({"provider": "stub", "qualified_target_per_second": campaign["target_per_second"], "runs": output}, indent=2))


if __name__ == "__main__":
    verify(Path(sys.argv[1]))
