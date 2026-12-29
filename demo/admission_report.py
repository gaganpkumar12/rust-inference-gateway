"""Offline scorecard generated from the raw paired request evidence."""
from pathlib import Path
import sys

from admission_compare import SCENARIOS
from replay_admission import replay
from scheduler_compare import schedule

PAGE = """<!doctype html>
<html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Adaptive admission · Rust inference gateway</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#f2f5f7;color:#142b3c;font:16px/1.5 system-ui}
main{max-width:1000px;margin:auto;padding:26px}header{color:#306075;font-size:12px;font-weight:800;letter-spacing:.12em}
h1,h2{line-height:1.17;letter-spacing:-.025em;margin:10px 0}h1{font-size:clamp(26px,4vw,39px)}h2{font-size:21px}
section{background:white;border:1px solid #d5e0e6;border-radius:12px;padding:18px;margin-top:16px}
p{max-width:82ch;margin:8px 0}.muted,small{font-size:14px;color:#496071}
.legend{display:flex;gap:18px;flex-wrap:wrap;margin:14px 0}.legend span:before{display:inline-block;content:"";width:11px;height:11px;background:var(--c);margin-right:6px}
.bar{display:flex;overflow:hidden;border-radius:5px;height:38px;width:100%;background:#eee}
.bar b{display:grid;place-content:center;color:white;font-size:15px}h3{font-size:15px;margin:14px 0 4px}
table{border-collapse:collapse;width:100%;font-size:14px;font-variant-numeric:tabular-nums;white-space:nowrap}
.scroll{overflow:auto}th,td{text-align:right;border-bottom:1px solid #dce4ea;padding:9px 6px}
th{color:#305264}th:first-child,td:first-child{text-align:left}summary{color:#135769;cursor:pointer;font-weight:700}
@media(max-width:630px){main{padding:12px}section{padding:13px}.legend{gap:10px;font-size:13px}}
</style><main><header>RUST INFERENCE GATEWAY &nbsp; / &nbsp; 8 GB MAC</header>
<h1>What happened to requests under overload?</h1>
<p>Each mode received 1,152 measured requests across four paired trials. Both tenants offered 12 requests per second. The gateway had two shared workers, a 150 ms queue limit and a 180 ms local provider.</p>"""


def table(head, rows):
    columns = "".join(f"<th>{v}</th>" for v in head)
    body = "".join("<tr>"+"".join(f"<td>{v}</td>" for v in row)+"</tr>" for row in rows)
    return f'<div class="scroll"><table><thead><tr>{columns}</tr></thead><tbody>{body}</tbody></table></div>'


def render(root):
    results = replay(root)
    off, on = [results[k]["overload"] for k in ("off","on")]
    categories = [("timely","Timely answers","#08665d"),("timeouts","Queue timeouts","#814323"),
                  ("early","Early rejections","#2c598a"),("other_misses","Other misses","#655084")]
    body = PAGE + '<section><h2>Request outcomes</h2>'
    if off["timeouts"] and off["refusal_ms"]:
        timeout_change = 100*(on["timeouts"]/off["timeouts"] - 1)
        wait_change = 100*(on["refusal_ms"]/off["refusal_ms"] - 1)
        body += (f'<p>With adaptive admission, queue timeouts changed by <b>{timeout_change:+.1f}%</b>, '
                 f'total time spent waiting for refusals by <b>{wait_change:+.1f}%</b> and '
                 f'timely answers by <b>{on["timely"]-off["timely"]:+d}</b>.</p>')
    body += '<div class="legend">'
    for key,label,color in categories:
        if off[key] or on[key]:
            body += f'<span style="--c:{color}">{label}</span>'
    body += '</div>'
    for name,data in [("Admission off",off),("Admission on",on)]:
        body += f'<h3>{name}</h3><div class="bar">'
        for key,label,color in categories:
            n = data[key]
            if n:
                share = 100*n/data["offered"]
                body += (f'<b title="{label} · {n}" style="width:{share}%;background:{color}">'
                         f'{n if share >= 6 else ""}</b>')
        body += '</div>'
    body += '<p class="muted">Both early rejections and queue timeouts return HTTP 429. Only a successful, verified answer inside 2.5 seconds earns credit.</p>'
    rows = [(label,off[k],on[k]) for k,label,_ in categories]
    rows += [("Timely answers by tenant (A / B)",f"{off['a']} / {off['b']}",f"{on['a']} / {on['b']}"),
             ("Median queue timeout (ms)",off["timeout_median_ms"],on["timeout_median_ms"]),
             ("Median early refusal (ms)","—",on["early_median_ms"])]
    rows += [(label,off[key],on[key]) for key,label in [
        ("max_gap","Largest difference in tenant answers"),("worst_silence_ms","Longest gap without an answer (ms)"),
        ("completion_p95_ms","Timely answer p95 (ms)")]]
    rows += [("Combined rejection wait (seconds)",round(off["refusal_ms"]/1000,2),round(on["refusal_ms"]/1000,2))]
    body += table(["Measured outcome","Off","On"],rows)
    body += '<p class="muted">Combined rejection wait sums client time across all early refusals and queue timeouts. Concurrent waits overlap. Longest gap includes the edges of each 12-second measurement window.</p>'
    body += '</section><section><h2>Did the tenants keep equal access?</h2>'
    body += '<p class="muted">Each row compares the same arrival schedule with admission off and on. Counts in the last row use a lighter workload of two offers per second per tenant.</p>'
    rows = []
    for a,b in zip(results["off"]["runs"],results["on"]["runs"]):
        offsets = schedule(SCENARIOS[a["pair"]-1][0])["offset_ms"]
        diff = offsets["b"]-offsets["a"]
        lead = ("A" if diff>0 else "B")+f" leads by {abs(diff)} ms" if diff else "Together"
        if a["per_tenant_rate"]==2:
            lead = "Light load"
        rows.append([lead, f"{a['a']} / {a['b']}",f"{b['a']} / {b['b']}", f"{a['timeouts']} → {b['timeouts']}",
                     b["early"],f"{a['completion_p95_ms']} → {b['completion_p95_ms']}"])
    body += table(["Schedule","A / B off","A / B on","Timeouts","Early","Answer p95 (ms)"],rows)
    body += """</section><section><details><summary>How the gateway decides</summary>
<p>When all workers are busy, the gateway estimates their remaining times using the fastest of the last eight completed jobs in that pool. It applies an extra 10% margin before refusing work. A tenant below its weighted share can still queue.</p>
<p>Each measurement used the same executable and a fresh local database table. Setup traffic and the first two seconds of offers are excluded from the chart. The request audit includes warm-up for billing checks. The driver had to meet a 20 ms p95 scheduling lag limit for each tenant in both runs. The runner saves any failed timing checks separately. These synthetic results describe this Mac during testing.</p>
</details></section></main></html>"""
    return body


if __name__ == "__main__":
    print(render(Path(sys.argv[1])))
