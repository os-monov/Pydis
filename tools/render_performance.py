"""Plot TypeScript and pydis wall times from the published benchmark summaries.

Run with matplotlib installed: python tools/render_performance.py
"""
import json
from pathlib import Path

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator, StrMethodFormatter

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / 'benchmarks/harness/results/current'
continuation = json.loads((RESULTS / 'continuation-summary.json').read_text())
sdk = json.loads((RESULTS / 'sdk-summary.json').read_text())
workloads = [
    ('Request history', '40 requests over an 800-turn history', continuation['request-history']),
    ('Cold continuation', 'Restore + 20 turns + 160 tool calls', continuation['tool-continuation']),
    ('Subagent discovery', 'First + repeated reads; 16 children', continuation['catalog']),
    ('SDK session', 'Boot + 100 turns + 800 file views + shutdown', sdk),
]

plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 10,
                     'svg.hashsalt': 'pydis-performance'})
fig, axes = plt.subplots(2, 2, figsize=(12, 7), dpi=180)
fig.subplots_adjust(left=.18, right=.97, top=.81, bottom=.08, hspace=.9, wspace=.74)
fig.suptitle('Cordis (TypeScript) vs pydis (Python)', fontsize=18, y=.965)
fig.text(.5, .9, 'Median wall time (ms) · lower is better', ha='center', fontsize=11)

for ax, (title, description, results) in zip(axes.flat, workloads, strict=True):
    metrics = [results[language]['totalMs'] for language in ('typescript', 'python')]
    medians = [m['median'] for m in metrics]
    errors = [[m['median']-m['min'] for m in metrics], [m['max']-m['median'] for m in metrics]]
    maximum = max(m['max'] for m in metrics)
    ax.barh([1,0], medians, height=.43, color=['#8b929a', '#3976ad'], xerr=errors,
            error_kw={'ecolor':'#222222', 'elinewidth':1, 'capsize':3}, zorder=3)
    ax.set_yticks([1,0], ['Cordis (TypeScript)', 'pydis (Python)'])
    ax.set_xlim(0, maximum*1.29)
    ax.set_ylim(-.55,1.55)
    ax.set_title(title, fontsize=12, loc='left', pad=27)
    ax.text(0,1.06,description,transform=ax.transAxes,fontsize=9,color='#555555')
    ax.set_xlabel('ms', labelpad=3, color='#555555', fontsize=9)
    ax.xaxis.set_major_locator(MaxNLocator(nbins=4))
    ax.xaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'))
    ax.grid(axis='x',color='#e5e5e5',linewidth=.7,zorder=0)
    ax.tick_params(axis='both',length=0,labelsize=9)
    for side in ('top','right','left'):
        ax.spines[side].set_visible(False)
    ax.spines['bottom'].set_color('#cccccc')
    for y,metric in zip([1,0],metrics,strict=True):
        value=metric['median']
        label=f'{value:,.2f}' if value < 10 else f'{value:,.1f}'
        ax.text(metric['max']+maximum*.035,y,label,va='center',fontsize=10)

output=ROOT/'docs/assets'
output.mkdir(parents=True,exist_ok=True)
fig.savefig(output/'performance.png',dpi=180,facecolor='white')
fig.savefig(output/'performance.svg',facecolor='white',metadata={'Date':None})
svg=output/'performance.svg'
svg.write_text('\n'.join(line.rstrip() for line in svg.read_text().splitlines())+'\n')
plt.close(fig)
