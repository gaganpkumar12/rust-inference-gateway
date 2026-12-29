"""Make an offline, self-contained comparison after verifying every trial."""
import json
from pathlib import Path
import sys

from fairness_audit import replay as legacy_replay, require
from replay_scheduler import replay


def by_second(folder, label, tenant):
    rows = [json.loads(row) for row in (folder/f"{label}-{tenant}.jsonl").read_text().splitlines()]
    counts = [0] * 12
    for r in rows:
        if r["steady"] and r["status"] == 200 and r["end_to_end_ms"] <= 2500:
            counts[r["ordinal"] // 12 - 2] += 1
    return counts


def render(base):
    report = replay(base)
    historic = base.parent / "offsets-117"
    archive = legacy_replay(historic)["trial-1-cell-1"]
    for variant, rows in report["runs"].items():
        for row in rows:
            label = f"pair-{row['pair']}"
            row["series"] = {t:by_second(base/label/variant, label, t) for t in "ab"}
            require(all(sum(row["series"][t]) == row[t] for t in "ab"), "per-second totals changed")
    old = {t:by_second(historic, "trial-1-cell-1", t) for t in "ab"}
    require(all(sum(old[t]) == archive[t]["qualified"] for t in "ab"), "archived totals changed")
    # Embed only numeric chart data and computed summaries.
    data = dict(archive=old, **report)
    return HTML.replace("DATA_GOES_HERE",json.dumps(data).replace("<",r"\u003c"))


HTML = """<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Shared workers · Scheduler investigation</title>
<style>
*{box-sizing:border-box}body{margin:0;background:#f2f5f6;color:#13293a;font:16px/1.5 system-ui}
main{max-width:1020px;padding:22px 28px;margin:auto}header{font-size:12px;letter-spacing:1.7px;font-weight:750;color:#265973}
h1,h2{line-height:1.16;letter-spacing:-.035em;margin:.4em 0}h1{font-size:clamp(26px,5vw,42px)}h2{font-size:22px}
p{max-width:79ch;margin:8px 0 16px}.note,small{color:#415e6e;font-size:14px}
section{background:white;border:1px solid #d7e1e6;border-radius:12px;padding:20px;margin:16px 0}
.metrics{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin:18px 0}
.metric{padding:14px;background:#193c51;color:white;border-radius:10px;font-size:14px}
.metric b{display:block;font-size:clamp(18px,2.6vw,28px);font-variant-numeric:tabular-nums}
.row{display:grid;grid-template-columns:80px repeat(12,1fr) 54px;gap:4px;margin:5px 0;align-items:center;text-align:center;font-variant-numeric:tabular-nums}
.row span{border-radius:4px;font-weight:650;padding:7px 0;font-size:15px}
.row strong{text-align:left;font-size:14px}.row.head{font-size:12px;color:#506577}
button{font:inherit;background:white;color:#15546d;border:1px solid #8ba2b2;border-radius:6px;padding:5px 12px;cursor:pointer;margin:3px 4px 3px 0}
button[aria-pressed=true]{background:#17465a;color:white}button:focus-visible{outline:3px solid #f09a29}
table{width:100%;border-collapse:collapse;font-variant-numeric:tabular-nums;font-size:14px;white-space:nowrap}
td,th{text-align:right;padding:9px;border-bottom:1px solid #d7e1e6}td:first-child,th:first-child{text-align:left}
th{color:#295367}.scroll{overflow:auto}.grid{min-width:535px}h3{font-size:16px;margin:16px 0 5px}
@media(max-width:650px){main{padding:14px}section{padding:12px}.metrics{grid-template-columns:1fr}.metric b{display:inline;float:right}.metric{line-height:26px}}
</style><main><header>RUST INFERENCE GATEWAY &nbsp; / &nbsp; LOCAL BENCHMARK</header>
<h1>Who got the two shared workers?</h1>
<p>Two tenants each offered 144 requests over 12 seconds. A timely answer needed a successful response within 2.5 seconds, a provider receipt and a matching charge.</p>
<div class="metrics" id="stats"></div>
<section><h2>The original 60 to 35 split</h2>
<p>Of the requests offered during the first five seconds, A got 33 timely answers and B got 8. In the remaining seven seconds, they got 27 each.</p>
<div class="scroll"><div id="arch" class="grid"></div></div>
<p class="note">Each cell counts timely answers by the second the requests were scheduled. Darker cells mean more successes. Each tenant offered 12 requests per second.</p></section>
<section><h2>Replay a matched pair</h2><div id="buttons" role="group" aria-label="Choose pair"></div>
<div aria-live="polite" id="pair"></div></section>
<section><h2>All measured pairs</h2><div class="scroll"><table><thead><tr><th>Start</th><th>Original A / B</th><th>Fixed A / B</th><th>Gap</th><th>Longest silence (ms)</th><th>p95 (ms)</th></tr></thead><tbody id="rows"></tbody></table></div>
<p class="note">Arrows show original → fixed. Gap is the absolute difference between tenants. Silence includes the edges of the measured window. Latency p95 covers timely responses. The original 60 / 35 run is separate from the six matched pairs.</p></section>
<section><h2>What changed</h2><p>The old scheduler counted a turn before it knew if the caller was still waiting. A timed-out request could use B's turn, letting A claim both workers. The fix removes cancelled requests and checks that a live request can start before spending the turn.</p>
<p class="note">8 GB Apple Silicon Mac · 2 shared workers · 150 ms queue timeout · 180 ms local provider delay · 2 s warm-up. These are local overload tests with synthetic requests. Fairness can improve while many requests still time out.</p></section></main>
<script>
const data=DATA_GOES_HERE;
const el=id=>document.getElementById(id);
const {before,after}=data.summary;
const metrics=[['Median gap','median_absolute_gap'],['Worst silence (ms)','worst_silence_ms'],['Timely answers','qualified']];
el('stats').innerHTML=metrics.map(([k,v])=>'<div class="metric">'+k+'<b>'+before[v]+' → '+after[v]+'</b></div>').join('');
function chart(series){
 let html='<div class="row head"><strong>Second</strong>'+Array.from({length:12},(_,i)=>'<div>'+(i+1)+'</div>').join('')+'<div>Total</div></div>';
 for (const t of ['a','b']){
  let cells=series[t].map(v=>'<span style="color:'+(v>=5?'white':'#102834')+';background:'+ (v>=5?(t==='a'?'#145678':'#096655'):'rgba('+(t==='a'?'31,113,167':'10,144,119')+','+(.04+v*.11)+')')+'">'+v+'</span>').join('');
  html+='<div class="row"><strong>Tenant '+t.toUpperCase()+'</strong>'+cells+'<b>'+series[t].reduce((a,b)=>a+b,0)+'</b></div>';
 }
 return html;
}
function lead(r){const d=r.offset_b_minus_a_ms;return d===0?'Together':(d>0?'A':'B')+' first by '+Math.abs(d)+' ms'}
el('arch').innerHTML=chart(data.archive);
function show(i){
 const l=data.runs.before[i],r=data.runs.after[i];
 for(const [j,b] of Array.from(el('buttons').children).entries()) b.setAttribute('aria-pressed',String(i===j));
 el('pair').innerHTML='<p>'+lead(l)+' · gap '+l.gap+' → '+r.gap+' · queue timeouts '+l.queue_timeouts+' → '+r.queue_timeouts+'</p><div class="scroll"><div class="grid"><h3>Original</h3>'+chart(l.series)+'<h3>Fixed</h3>'+chart(r.series)+'</div></div>';
}
data.runs.before.forEach((l,i)=>{
 const r=data.runs.after[i],b=document.createElement('button');
 b.textContent='Pair '+(i+1);b.onclick=()=>show(i);el('buttons').append(b);
 const cols=[lead(l),l.a+' / '+l.b,r.a+' / '+r.b,...['gap','worst_silence_ms','completion_p95_ms'].map(k=>l[k]+' → '+r[k])];
 el('rows').insertAdjacentHTML('beforeend','<tr>'+cols.map(v=>'<td>'+v+'</td>').join('')+'</tr>');
});show(0);
</script></html>
"""


if __name__ == "__main__":
    print(render(Path(sys.argv[1])), end="")
