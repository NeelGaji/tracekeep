"""Measure the existing Spark feature pipeline using HDFS and standalone workers."""
import argparse, json, time, urllib.request
from pathlib import Path
import pandas as pd
from pyspark import StorageLevel
from common import lab_path, local_path, spark_session, wait_workers
from retention.ingest.calls import read_raw, clean
from retention.features.traces import build_trace_features
from retention.selection.base import git_short_hash


def stages(spark):
    try:
        url=spark.sparkContext.uiWebUrl+'/api/v1/applications/'+spark.sparkContext.applicationId+'/stages'
        with urllib.request.urlopen(url,timeout=10) as f: rows=json.load(f)
        return sum(int(s.get('shuffleWriteBytes',0)) for s in rows if s.get('status')=='COMPLETE')
    except Exception: return None


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--dataset',required=True);p.add_argument('--raw',required=True);p.add_argument('--size',required=True,type=int)
    p.add_argument('--workers',type=int,choices=[0,1,2,4],required=True);p.add_argument('--tag',required=True);p.add_argument('--commit',default=None)
    a=p.parse_args(); root=lab_path(a.dataset);local=local_path(a.dataset)
    if not a.tag or not all(c.isalnum() or c in '-_' for c in a.tag): raise ValueError('Invalid tag')
    if a.workers:wait_workers(a.workers)
    spark=spark_session('TraceKeep benchmark '+a.tag,a.workers)
    try:
        sc=spark.sparkContext
        if a.workers:
            deadline=time.monotonic()+90
            while sc._jsc.sc().getExecutorMemoryStatus().size()-1<a.workers and time.monotonic()<deadline: time.sleep(1)
            actual=sc._jsc.sc().getExecutorMemoryStatus().size()-1
            if actual!=a.workers:raise RuntimeError(f'Expected {a.workers} executors, got {actual}')
        else: actual=0
        before=stages(spark);t0=time.perf_counter()
        raw=read_raw(spark,a.raw).repartition(16).persist(StorageLevel.DISK_ONLY)
        n=raw.count(); t1=time.perf_counter()
        if n!=a.size: raise ValueError(f'Requested {a.size} rows but input has {n}')
        records,_=clean(raw);records=records.persist(StorageLevel.DISK_ONLY);clean_n=records.count();t2=time.perf_counter()
        dest=f'{root}/bench/{a.tag}-w{a.workers}-n{a.size}'
        build_trace_features(records).write.mode('errorifexists').parquet(dest);t3=time.perf_counter()
        after=stages(spark); traces=spark.read.parquet(dest).count()
        row=dict(dataset=a.dataset,tag=a.tag,requested_workers=a.workers,actual_executors=actual,master=sc.master,
                 source_commit=a.commit or git_short_hash(),raw_rows=n,clean_rows=clean_n,traces=traces,read_s=t1-t0,clean_s=t2-t1,features_s=t3-t2,total_s=t3-t0,
                 records_per_s=n/(t3-t0),shuffle_write_bytes=after-before if before is not None and after is not None else None,
                 shuffle_partitions=16,executor_cores=1,executor_memory='1g',driver_memory=sc.getConf().get('spark.driver.memory','default'),physical_hosts=1,output=dest)
        pd.DataFrame([row]).to_csv(local/f'benchmark-{a.tag}-w{a.workers}-n{a.size}.csv',index=False);print(json.dumps(row,indent=2))
    finally:spark.stop()

if __name__=='__main__':main()
