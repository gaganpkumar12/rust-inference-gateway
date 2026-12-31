"""Query all provisioned panels through Grafana and verify a live reconciliation."""
import json
import math
import time
from urllib.parse import urlencode
from urllib.request import urlopen

GRAFANA = "http://127.0.0.1:13000"
TIERS = {"basic", "pro", "enterprise"}


def get(path):
    with urlopen(GRAFANA + path, timeout=30) as response:
        return json.load(response)


def query(expr, at):
    result = get("/api/datasources/proxy/uid/gateway-prom/api/v1/query?" + urlencode({"query": expr, "time": at}))
    if result["status"] != "success" or not result["data"]["result"]:
        raise RuntimeError(f"Missing data for {expr}. Allow one burst to drain.")
    return result["data"]["result"]


def check():
    panels = get("/api/dashboards/uid/inference-live")["dashboard"]["panels"]
    # Pin every query to the same snapshot even if a burst ends during this check.
    at = time.time() - 1

    def scalar(expr):
        rows = query(expr, at)
        if len(rows) != 1:
            raise RuntimeError(f"Expected one series for {expr}")
        return float(rows[0]["value"][1])

    for panel in panels:
        for target in panel["targets"]:
            rows = query(target["expr"], at)
            if target["legendFormat"] == "{{tier}}" and {r["metric"]["tier"] for r in rows} != TIERS:
                raise RuntimeError("Missing a tier in " + panel["title"])
    if scalar('sum(up{job=~"gateway|reconciliation"})') != 2:
        raise RuntimeError("Both exporters must be healthy")
    if scalar('gateway_billing_healthy') != 1 or scalar('time()-gateway_billing_checked_timestamp_seconds') > 45:
        raise RuntimeError("Billing snapshot unavailable or stale")
    if scalar('abs(gateway_billing_provider_units-gateway_billing_ledger_units) + gateway_billing_gap_units + gateway_billing_invalid_lanes') != 0:
        raise RuntimeError("Billing mismatch")
    summary = {"panels": len(panels), "sample_time": at}
    for metric in ("tenants", "rounds", "provider_units", "ledger_units", "gap_units", "receipts"):
        summary[metric] = int(scalar("gateway_billing_" + metric))
    for name, expr in {
        "successful_responses": 'gateway_responses_total{outcome="ok"}',
        "provider_calls": "gateway_provider_duration_seconds_count",
        "borrowed_starts": "gateway_borrowed_starts_total",
        "starvation_events": "gateway_starvation_events_total",
        "unserved_queue_events": "gateway_unserved_queue_events_total",
    }.items():
        values = {r["metric"]["tier"]: float(r["value"][1]) for r in query(expr, at)}
        if set(values) != TIERS or not all(map(math.isfinite, values.values())):
            raise RuntimeError(f"Invalid {name}")
        summary[name] = values
    if not all(summary["successful_responses"].values()) or not any(summary["borrowed_starts"].values()):
        raise RuntimeError("No borrowing or a tier has no successes yet")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    check()
