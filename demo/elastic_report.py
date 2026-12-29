"""Generate a standalone comparison from the verified three-policy experiment."""
from pathlib import Path
import sys

from replay_elastic import MODES, replay, timely
from skew import PROFILES
from skew_report import strip

NAMES = ("Shared", "Strict", "Elastic")
HEAD = """<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Elastic borrowing | Rust inference gateway</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#eff4f5;color:#193448;font:16px/1.5 system-ui}
main{max-width:980px;margin:auto;padding:28px 20px}header{font-size:12px;letter-spacing:.13em;font-weight:750;color:#336376}
h1{font-size:clamp(28px,4vw,39px);line-height:1.15;letter-spacing:-.04em;margin:.36em 0}
h2{font-size:20px;letter-spacing:-.02em;margin:0 0 6px}p{max-width:86ch;margin:6px 0}
section{background:white;border:1px solid #d6e1e5;padding:20px;border-radius:12px;margin:16px 0}
small,.note{color:#486073;font-size:14px}.scroll{overflow:auto}table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}
td,th{text-align:right;padding:8px 5px;font-size:15px;border-bottom:1px solid #e4ebef;white-space:nowrap}
td:first-child,th:first-child{text-align:left}th{color:#396679}td:last-child{font-weight:650;color:#005e58}
summary{cursor:pointer;font-weight:650}details{padding:13px 0;border-top:1px solid #d6e1e5}details:first-of-type{margin-top:12px}
.track{display:grid;grid-template-columns:72px 1fr 62px;align-items:center;gap:8px;margin:8px 0;font-size:14px}
.strip{display:flex;gap:2px}.strip b{flex:1;display:grid;place-content:center;height:26px;font-size:13px;color:white;border-radius:2px}
.yes{background:#00685e}.no{background:#9b421e}.track strong{text-align:right}
.bar{background:#edf2f5;display:flex;border-radius:4px;overflow:hidden;height:30px}
.bar b{background:#375e88;text-align:center;color:white;line-height:30px}
.bar b:first-child{background:#00685e}
@media(max-width:600px){section{padding:13px}main{padding:18px 9px}.track{grid-template-columns:1fr auto;gap:2px}.strip,.bar{grid-row:2;grid-column:1/-1}.strip b{min-width:0;font-size:11px}}
</style><main><header>RUST INFERENCE GATEWAY &nbsp; / &nbsp; APPLE M1 · 8 GB</header>
<h1>Can spare capacity serve a busier tenant?</h1>
<p>Two workers, a 150 ms queue limit and 10× traffic skew. Each policy saw 792 measured offers across the same four schedules. A timely answer had to finish within 2.5 seconds and match a provider receipt and charge.</p>
<section><h2>Timely answers</h2>
<p class="note">Green shows the smaller tenant. Blue shows the larger tenant. The longest bar sets the scale.</p>"""


def render(root):
    report = replay(root)
    data = [report[m] for m in MODES]
    peak = max(1, *(d["timely"] for d in data))
    html = HEAD
    for label, row in zip(NAMES, data):
        bars = ""
        for role in ("small", "large"):
            n = row["totals"][role]["timely"]
            bars += f'<b style="width:{100*n/peak:.3f}%" title="{role} · {n}">{n if n/peak > .07 else ""}</b>'
        html += f'<div class="track">{label}<div class="bar">{bars}</div><strong>{row["timely"]}</strong></div>'
    comparison = report["comparison"]
    pct = comparison["recovery_pct"]
    html += f'<p>The change from strict to elastic was <strong>{comparison["strict_to_elastic_gain"]:+d} timely answers</strong>.'
    if pct is not None:
        html += f' That recovers <strong>{pct}%</strong> of the difference between shared and strict.'
    html += '</p>'
    html += '<div class="scroll"><table><thead><tr><th>All runs</th><th>Shared</th><th>Strict</th><th>Elastic</th></tr></thead><tbody>'
    for label, value in [
        ("Smaller tenant / 72", lambda r: r["totals"]["small"]["timely"]),
        ("Larger tenant / 720", lambda r: r["totals"]["large"]["timely"]),
        ("Timely answers/s", lambda r: f'{r["timely"]/48:.2f}'),
        ("Smaller tenant’s timely p95 (ms)", lambda r: r["totals"]["small"]["p95_ms"] or "—"),
        ("Smaller tenant’s longest silence (ms)", lambda r: r["totals"]["small"]["worst_silence_ms"]),
        ("Most consecutive small-tenant misses", lambda r: r["totals"]["small"]["max_misses"]),
        ("Fairness check", lambda r: "Pass" if r["passed"] else "Fail"),
    ]:
        html += f"<tr><td>{label}</td>" + "".join(f"<td>{value(r)}</td>" for r in data) + "</tr>"
    html += """</tbody></table></div></section><section><h2>Each smaller-tenant offer</h2>
<p class="note">✓ means timely. × means missed. Hover for latency. Totals below each timeline include both tenants in shared, strict and elastic order.</p>"""
    for runs in zip(*(row["trials"] for row in data)):
        case = runs[0]
        rate, delays, _ = PROFILES[case["profile"]]
        html += (f'<details open><summary>Smaller tenant {case["small"]["tenant"].upper()} · {rate*10} vs {rate} requests/s'
                 f' · {case["profile"]}</summary><small>Stub delays in ms &nbsp; {" / ".join(map(str,delays))}</small>')
        for mode, label, row in zip(MODES, NAMES, runs):
            html += strip(root, mode, row, label)
        html += (f'<small>Timely totals &nbsp; {" / ".join(str(timely(r)) for r in runs)}'
                 f' &nbsp; · &nbsp; Worker loans including warm-up &nbsp; {sum(runs[2]["loans_with_warmup"].values())}</small></details>')
    html += """</section><section><h2>How to interpret the result</h2>
<p>Strict limits each tenant to one worker. Elastic can lend the second slot when a peer is idle and gives a waiting peer first claim on the next free worker. A running provider call cannot be interrupted.</p>
<p class="note">Every run must deliver at least 90% of smaller-tenant offers, miss at most one consecutively, keep silence within 2.5 arrival intervals and keep serving the larger tenant to pass fairness. Each run includes 12 measured seconds after two seconds of warm-up. Synthetic local results do not guarantee production latency.</p></section></main></html>"""
    return html


if __name__ == "__main__":
    print(render(Path(sys.argv[1])))
