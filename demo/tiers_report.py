"""Standalone report for the replayed tier experiment."""
from collections import Counter
from pathlib import Path
import sys

from replay_tiers import replay
from tiers import MODES, TIERS, SECONDS, WARMUP, workload

HEAD = """<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Subscription tiers · Rust inference gateway</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#eef3f5;color:#162e40;font:16px/1.5 system-ui}
main{max-width:1010px;margin:auto;padding:24px 18px}header{font-size:12px;letter-spacing:.13em;font-weight:750;color:#335f73}
h1{font-size:clamp(28px,4vw,38px);line-height:1.14;letter-spacing:-.035em;margin:.35em 0}
h2,h3{margin:0 0 6px;letter-spacing:-.02em}h2{font-size:22px}h3{font-size:17px;margin-top:18px}
p{max-width:85ch;margin:7px 0}section{background:white;border:1px solid #d1dfe3;padding:21px;border-radius:12px;margin:17px 0}
small,.note{color:#466378;font-size:14px}.scroll{overflow:auto}table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}
td,th{text-align:right;padding:7px 6px;font-size:14px;border-bottom:1px solid #e4ebef;white-space:nowrap}
td:first-child,th:first-child{text-align:left}th{color:#38637b}td:last-child{font-weight:650;color:#005e58}
summary{cursor:pointer;font-weight:650;color:#204d64}details{padding:11px 0;border-top:1px solid #d6e1e5}
.track{display:grid;grid-template-columns:90px 1fr 60px;align-items:center;gap:8px;margin:7px 0;font-size:14px}
.track strong{text-align:right}.bar{background:#edf2f5;display:flex;border-radius:4px;overflow:hidden;height:29px}
.bar b{background:#426584;text-align:center;color:white;line-height:29px}
.track:nth-child(3) b{background:#00695e}.track:nth-child(2) b{background:#78532e}
.heat{display:grid;grid-template-columns:repeat(12,1fr);gap:3px;min-width:300px}
.heat i{border-radius:3px;padding:2px 3px;text-align:center;font:12px/18px system-ui}
@media(max-width:630px){main{padding:16px 9px}section{padding:13px}.track{grid-template-columns:67px 1fr 38px}}
</style><main><header>RUST INFERENCE GATEWAY &nbsp; / &nbsp; APPLE M1 · 8 GB</header>
<h1>Who gets a worker when traffic spikes?</h1>
<p>Basic, Pro and Enterprise have weights of 1, 2 and 3. The weighted policy keeps one slot available per tenant and lends additional capacity to active queues. A running job keeps its worker until completion.</p>"""


def table(headers, rows):
    head = "".join(f"<th>{h}</th>" for h in headers)
    body = "".join("<tr>" + "".join(f"<td>{v}</td>" for v in row) + "</tr>" for row in rows)
    return f'<div class="scroll"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'


def heat(times):
    counts = Counter(t//1000-WARMUP for t in times)
    result = '<div class="heat">'
    for i in range(SECONDS):
        n = counts[i]
        color = "#075f57" if n >= 10 else "#9dd6cf" if n >= 4 else "#dae9ef" if n else "#f4f6f8"
        result += (f'<i title="Second {i+1} · {n} offers" style="background:{color};'
                   f'color:{"white" if n>=10 else "#163444"}">{n}</i>')
    return result + "</div>"


def render(root):
    report = replay(root)
    page = HEAD
    for count, modes in report["sizes"].items():
        n = int(count)
        data = [modes[k] for k in MODES]
        shared, strict, weighted = data
        workers = 8*n//5
        gain = weighted["timely"]-strict["timely"]
        peak = max(1, *(d["timely"] for d in data))
        page += (f'<section><h2>{n} tenants · {workers} workers</h2>'
                 f'<p>Each policy received {weighted["offered"]:,} offers over two 12-second trials. '
                 f'Weighted elastic delivered <b>{gain:+d} timely answers</b> relative to strict isolation.</p><div>')
        for label, row in zip(("Shared","Strict","Weighted"), data):
            v = row["timely"]
            page += (f'<div class="track">{label}<div class="bar"><b style="width:{100*v/peak:.3f}%"></b></div>'
                     f'<strong>{v}</strong></div>')
        page += "</div>"
        rows = [
            ["Timely answers per second", *[f'{r["timely"]/(SECONDS*len(r["trials"])):.2f}' for r in data]],
            ["Light Basic requests served", *[f'{r["light"]["timely"]}/{r["light"]["offered"]}' for r in data]],
            ["Longest light-tenant silence (ms)", *[r["light_worst_silence_ms"] for r in data]],
            ["Access checks", *["Pass" if r["passed"] else "Fail" for r in data]],
        ]
        for tier in TIERS:
            rows.append([tier.title()+" timely / offered", *[
                f'{r["tiers"][tier]["timely"]}/{r["tiers"][tier]["offered"]}' for r in data]])
        page += table(["Measured outcome","Shared","Strict","Weighted"], rows)
        page += (f'<p class="note">The weighted scheduler started {weighted["above_weight_starts_with_warmup"]} '
                 'jobs above the tenant’s base allocation, including warm-up. A loan does not necessarily add an answer.</p>'
                 '<h3>Inspect the bursts</h3><p class="note">Each shaded cell counts arrivals in one second. '
                 'Darker cells mark busier seconds. The last three columns count timely answers.</p>')
        for group in zip(*(d["trials"] for d in data)):
            trial = group[-1]
            seed = trial["seed"]
            schedule = workload(n, seed)[3]["offers"]
            page += f'<details><summary>Seed {seed} · {trial["offered"]} requests</summary>'
            rows = []
            for name, item in trial["tenants"].items():
                rows.append([name, item["tier"].title(), item["role"], heat(schedule[name]), item["offered"],
                            *[t["tenants"][name]["timely"] for t in group]])
            page += table(["Tenant","Tier","Load","Arrivals · seconds 1–12","Offers","Shared","Strict","Weighted"],rows)
            page += "</details>"
        page += "</section>"
    page += """<section><h2>Reading the measurements</h2>
<p>Shared rotates weighted queues, strict imposes hard tier limits and weighted elastic lends the unused additional slots. Compare policies within a tenant count. Pool sizes differ between sections.</p>
<p>Access requires every tenant to complete work in each trial. Each light Basic tenant must also receive at least 90% of its offers, miss at most one consecutively and spend no more than 2.5 seconds without an answer.</p>
<p class="note">Timely answers require a verified HTTP 200 within 2.5 seconds. Both seconds of warm-up are excluded from answer counts. Local provider delays range from 290 to 590 ms. The same seeded bursts run against all policies, with a 150 ms queue limit. These short local trials do not establish production performance.</p></section></main></html>"""
    return page


if __name__ == "__main__":
    print(render(Path(sys.argv[1])))
