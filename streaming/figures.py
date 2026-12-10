"""Supplemental report figures; never invent missing storage or streaming results."""
import argparse
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import pandas as pd


def save(fig, out, name):
    fig.tight_layout(); fig.savefig(out/f'{name}.png',dpi=220,bbox_inches='tight');plt.close(fig)


def lines(df,group,x,y,title,ylabel,out,name,scale=1):
    fig,ax=plt.subplots(figsize=(8,4.6))
    for key,d in df.groupby(group,sort=False):
        s=d.groupby(x)[y].agg(['mean','std']).sort_index()
        ax.errorbar(s.index,s['mean']*scale,yerr=s['std'].fillna(0)*scale,marker='o',capsize=3,label=str(key))
    ax.set(title=title,xlabel='Logical byte budget (%)',ylabel=ylabel);ax.grid(alpha=.25);ax.legend();save(fig,out,name)


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--out',type=Path,default=Path('output/supplemental_figures'))
    p.add_argument('--main',type=Path,default=Path('results/real_m1-m4b_v2.csv'));p.add_argument('--ablations',type=Path,default=Path('results/ablations.csv'))
    p.add_argument('--storage',type=Path);p.add_argument('--streaming',type=Path,nargs='+');p.add_argument('--cluster',type=Path,nargs='+');a=p.parse_args()
    a.out.mkdir(parents=True,exist_ok=True)
    main=pd.read_csv(a.main);main['budget_pct']=100*main.budget
    if 'select_ms' in main:
        lines(main,'method','budget_pct','select_ms','Selection runtime (not end-to-end)','Milliseconds',a.out,'selection_runtime')
    else:
        print('Selection runtime skipped: CSV has no select_ms column.')
    abl=pd.read_csv(a.ablations);abl['budget_pct']=100*abl.budget;abl['label']=abl.method+' / '+abl.variant
    for metric in ['slow_recall','rare_pattern_coverage','unseen_dep_recall','structural_anomaly_recall']:
        lines(abl,'label','budget_pct',metric,metric.replace('_',' ').title()+' — score-weight ablation','Percent',a.out,'ablation_'+metric,100)
    # These are the explicitly documented measurements in docs/benchmarks.md, not new runs.
    bench=pd.DataFrame({'rows':[100000,1000000,5000000,10000000],'runtime_s':[18.1,53.,228.5,433.7],'rows_per_s':[5515,18861,21883,23055]})
    bench.to_csv(a.out/'documented_local_benchmarks.csv',index=False)
    for y,title in [('runtime_s','Batch processing time (local Spark)'),('rows_per_s','Batch throughput (local Spark)')]:
        fig,ax=plt.subplots(figsize=(7,4));ax.plot(bench.rows/1e6,bench[y],marker='o');ax.set(title=title,xlabel='Million input records',ylabel='Seconds' if y=='runtime_s' else 'Records per second');ax.grid(alpha=.25);save(fig,a.out,y)
    if a.storage:
        s=pd.read_csv(a.storage);s['budget_pct']=100*s.budget
        lines(s,'method','budget_pct','total_physical_reduction','Physical storage reduction including audit','Percent',a.out,'physical_storage_reduction',100)
        for c in ['retained_parquet_bytes','decision_audit_bytes','shared_excluded_input_bytes']:s[c]/=1e6
        s['audit_mb']=s.decision_audit_bytes+s.shared_excluded_input_bytes
        lines(s,'method','budget_pct','audit_mb','Physical audit overhead','MB',a.out,'audit_overhead')
    else:print('Physical-storage figures skipped: supply measured --storage CSV.')
    if a.streaming:
        s=pd.concat([pd.read_csv(f) for f in a.streaming],ignore_index=True)
        s=s[~s.dataset.str.startswith('smoke-')]
        if not s.empty:
            fig,ax=plt.subplots(figsize=(7,4))
            for (mode,method,window),d in s.groupby(['mode','method','window_id']):
                ax.scatter(d.actual_replay_rate,d.window_close_to_output_s,label=f'{mode}/{method}/w{window}')
            ax.axhline(60,linestyle='--',label='60 s target');ax.set(title='Measured replay-window processing lag',xlabel='Actual traces replayed / second',ylabel='Seconds after replay close');ax.legend();ax.grid(alpha=.25);save(fig,a.out,'streaming_lag')
        else:print('No real streaming rows; smoke results excluded.')
    if a.cluster:
        s=pd.concat([pd.read_csv(f) for f in a.cluster],ignore_index=True);s=s[~s.dataset.str.startswith('smoke-')]
        if not s.empty:
            fig,ax=plt.subplots(figsize=(7,4))
            for n,d in s.groupby('raw_rows'):
                m=d.groupby('requested_workers').total_s.mean();ax.plot(m.index,m.values,marker='o',label=f'{n:,} rows')
            ax.set(title='Spark worker scaling (one physical host)',xlabel='Standalone workers (0 = local[2])',ylabel='Seconds');ax.legend();ax.grid(alpha=.25);save(fig,a.out,'worker_scaling')
    print('Saved available figures to',a.out)

if __name__=='__main__':main()
