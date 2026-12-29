"""Build an offline scorecard directly from independently reconciled request rows."""
import json
from pathlib import Path
import sys

from replay_skew import replay
from skew import PROFILES

PAGE = """<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>10× tenant traffic | Rust inference gateway</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#eff3f5;color:#122c3e;font:16px/1.5 system-ui}
main{max-width:990px;margin:auto;padding:28px 18px}header{font-size:12px;letter-spacing:.13em;font-weight:750;color:#396679}
h1{font-size:clamp(28px,4vw,38px);line-height:1.15;letter-spacing:-.035em;margin:.4em 0}
h2{font-size:20px;letter-spacing:-.02em;margin:0 0 6px}p{max-width:85ch;margin:6px 0}
section{background:white;border:1px solid #d6e1e5;padding:20px;border-radius:12px;margin:16px 0}
small,.note{color:#486073;font-size:14px}.scroll{overflow:auto}table{border-collapse:collapse;width:100%;font-variant-numeric:tabular-nums}
td,th{text-align:right;padding:8px 5px;font-size:15px;border-bottom:1px solid #e4ebef;white-space:nowrap}
td:first-child,th:first-child{text-align:left}th{color:#396679}
.status{font-size:13px;font-weight:650;color:#005e58}summary{cursor:pointer;font-weight:650}
details{padding:13px 0;border-top:1px solid #d6e1e5}details:first-of-type{margin-top:12px}
.track{display:grid;grid-template-columns:90px 1fr 62px;align-items:center;gap:8px;margin:8px 0;font-size:14px}
.strip{display:flex;gap:2px}.strip b{flex:1;display:grid;place-content:center;height:26px;font-size:13px;color:white;border-radius:2px}
.yes{background:#00685e}.no{background:#9b421e}.track strong{text-align:right}
@media(max-width:600px){section{padding:13px}main{padding:18px 9px}.track{grid-template-columns:1fr auto;gap:2px}.strip{grid-row:2;grid-column:1/-1}.strip b{min-width:0;font-size:11px}}
</style><main><header>RUST INFERENCE GATEWAY &nbsp; / &nbsp; 8 GB MAC</header>
<h1>Can a smaller tenant still get answers?</h1>
<p>One customer sent 10× more traffic. Both had equal weight. We tested each customer in both roles with two workers and the same 150 ms queue deadline.</p>"""


def strip(root, mode, row, label=None):
    folder = root / f"pair-{row['pair']}" / mode
    name = f"pair-{row['pair']}-{row['small']['tenant']}.jsonl"
    samples = sorted((json.loads(line) for line in (folder / name).read_text().splitlines()),
                     key=lambda r: r["ordinal"])
    html = ""
    for r in samples:
        if r["steady"]:
            ok = r["status"] == 200 and r["end_to_end_ms"] <= 2500
            outcome = "Timely" if ok else "Missed"
            html += (f'<b class="{"yes" if ok else "no"}" title="{outcome} · {r["end_to_end_ms"]} ms">'
                     f'{"✓" if ok else "×"}</b>')
    label = label or ("Protected" if mode == "protected" else "Shared")
    n = row["small"]
    return (f'<div class="track"><span>{label}</span><div class="strip">{html}</div>'
            f'<strong>{n["timely"]}/{n["offered"]}</strong></div>')


def render(root):
    report = replay(root)
    modes = ("shared", "protected")
    a, b = [report[m]["totals"] for m in modes]
    def cell(t, role):
        data = t[role]
        return f'{data["timely"]}/{data["offered"]} ({100*data["timely"]/data["offered"]:.1f}%)'
    metrics = [
        ("Small tenant, timely", cell(a, "small"), cell(b, "small")),
        ("Longest run of misses", a["small"]["max_misses"], b["small"]["max_misses"]),
        ("Longest silence (ms)", a["small"]["worst_silence_ms"], b["small"]["worst_silence_ms"]),
        ("Large tenant, timely", cell(a, "large"), cell(b, "large")),
        ("Total timely", *[t["small"]["timely"] + t["large"]["timely"] for t in (a,b)]),
    ]
    page = PAGE + """<section><h2>What changes when each tenant can use one worker?</h2>
<div class="scroll"><table><thead><tr><th>Four paired runs</th><th>Shared</th><th>Protected</th></tr></thead><tbody>"""
    for name, x, y in metrics:
        page += f"<tr><td>{name}</td><td>{x}</td><td>{y}</td></tr>"
    page += """</tbody></table></div><p class="note">A shared worker can serve either tenant. Under protection, a single tenant cannot occupy both. This leaves capacity idle when one tenant is quiet.</p></section>
<section><h2>Every small-tenant request</h2>
<p class="note">Read left to right in arrival order. ✓ means a verified answer within 2.5 seconds. × means a miss. Hover for end-to-end latency.</p>"""
    for x, y in zip(*(report[m]["trials"] for m in modes)):
        rate, delays, offset = PROFILES[x["profile"]]
        status = "Pass" if y["passed"] else "Fail"
        page += (f'<details open><summary>Small tenant {x["small"]["tenant"].upper()} · {rate*10} vs {rate} requests/s'
                 f' · <span class="status">{status}</span></summary>'
                 f'<small>Provider delays in ms &nbsp; {" / ".join(map(str,delays))} · Larger tenant leads by {offset} ms</small>')
        page += strip(root, "shared", x) + strip(root, "protected", y)
        page += (f'<small>Longest silence &nbsp; {x["small"]["silence_ms"]} → {y["small"]["silence_ms"]} ms'
                 f' &nbsp; · &nbsp; Large tenant answers &nbsp; {x["large"]["timely"]} → {y["large"]["timely"]}</small></details>')
    page += """</section><section><h2>How to read the test</h2>
<p>Each protected run must return at least 90% of small-tenant offers on time, miss at most one in a row and keep silence within 2.5 offer intervals. The large tenant must also make progress.</p>
<p class="note">The local stub repeats the same delay sequence by offered request number in each mode. Each run has 2 seconds of warm-up and 12 seconds of measurement. The audit checks individual charges and provider timings. Results apply to this two-tenant setup.</p></section></main></html>"""
    return page


if __name__ == "__main__":
    print(render(Path(sys.argv[1])))
