"""Check reviewed funding ceilings against independently deployed tenant-home cell manifests."""
from collections import Counter
import json
from pathlib import Path
import sys


def verify(path):
    plan = json.loads(path.read_text())
    owners = {}
    totals = Counter()
    for cell, config_path in sorted(plan["cells"].items()):
        configuration = json.loads((path.parent / config_path).read_text())
        for tenant, route in configuration["tenants"].items():
            if tenant in owners:
                raise ValueError(f"tenant {tenant} has duplicate home cells: {owners[tenant]}, {cell}")
            if tenant not in plan["ceilings"]:
                raise ValueError(f"tenant {tenant} has no authoritative funding ceiling")
            budget = sum(lane["budget_units"] for lane in route["lanes"])
            slots = sum(lane["slots"] for lane in route["lanes"])
            if any(lane["budget_units"] < 0 or lane["slots"] < 0 or lane["generation"] < 1 for lane in route["lanes"]):
                raise ValueError(f"bad grant for {tenant}")
            ceiling = plan["ceilings"][tenant]
            if budget > ceiling["budget_units"] or slots > ceiling["slots"]:
                raise ValueError(f"aggregate grant exceeds policy for {tenant}")
            owners[tenant] = cell
            totals["allocated_units"] += budget
            totals["allocated_slots"] += slots
            totals["unallocated_units"] += ceiling["budget_units"] - budget
            totals["unallocated_slots"] += ceiling["slots"] - slots
    if set(owners) != set(plan["ceilings"]):
        raise ValueError("ceilings must include exactly the tenants in the cell set")
    print(json.dumps({"owners": owners, "totals": totals}, indent=2))


if __name__ == "__main__":
    verify(Path(sys.argv[1]))
