"""Build the existing TraceKeep features/calibration, then export complete observed trace envelopes."""
import argparse
import json
from pathlib import Path
import yaml
from pyspark.sql import functions as F
from pyspark import StorageLevel
from common import lab_path, local_path, spark_session, save_json
from retention.ingest.calls import clean, read_raw, RAW_COLUMNS
from retention.features.traces import build_trace_features, build_trace_edges
from retention.features.calibration import fit_calibration


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--dataset',required=True)
    p.add_argument('--raw',required=True,help='HDFS CSV glob')
    p.add_argument('--max-traces-per-window',type=int,default=2000,help='0 = entire window; driver scoring is memory-bound')
    p.add_argument('--config',default='configs/base.yaml')
    p.add_argument('--calibration-from',help='Existing local calibration directory from earlier archives; do not refit on fresh evaluation data')
    a=p.parse_args()
    cfg=yaml.safe_load(Path(a.config).read_text())
    root=lab_path(a.dataset); local=local_path(a.dataset)
    if (local/'manifest.json').exists(): raise ValueError('Use a new dataset label for preparation.')
    if a.max_traces_per_window<0: raise ValueError('Invalid limit')
    spark=spark_session('TraceKeep prepare')
    try:
        raw=read_raw(spark,a.raw)
        records,invalid=clean(raw,window_ms=cfg['window_minutes']*60000)
        records=records.persist(StorageLevel.DISK_ONLY)
        last=records.agg(F.max('window_id')).first()[0]
        if last is None: raise ValueError('No valid calls')
        feats=build_trace_features(records,cfg['window_minutes']*60000,last)
        feats.write.mode('errorifexists').parquet(root+'/features')
        invalid.write.mode('errorifexists').parquet(root+'/excluded_inputs')
        feats=spark.read.parquet(root+'/features')
        edges,_=build_trace_edges(records,feats)
        edges.write.mode('errorifexists').parquet(root+'/edges')
        edges=spark.read.parquet(root+'/edges')
        c=cfg['calibration']
        if a.calibration_from:
            import shutil
            from retention.features.calibration import Calibration
            source=Path(a.calibration_from)
            cal=Calibration.load(spark,str(source))
            overlap=feats.filter(F.col('window_id').isin(cal.window_ids)).limit(1).count()
            if overlap: raise ValueError('Fresh validation data overlaps calibration windows')
            if feats.agg(F.min('window_id')).first()[0] <= max(cal.window_ids):
                raise ValueError('Fresh validation windows must follow calibration windows')
            shutil.copytree(source,local/'calibration')
        else:
            cal=fit_calibration(feats,edges,c['fraction'],c['slow_call_percentile'],c['rare_pattern_max_count'])
            cal.save(str(local/'calibration'))
        wins=[int(r.window_id) for r in feats.select('window_id').distinct().orderBy('window_id').collect() if r.window_id not in cal.window_ids]
        if not wins: raise ValueError('Need at least one held-out window')
        manifest={'dataset':a.dataset,'raw':a.raw,'calibration_windows':cal.window_ids,'window_minutes':cfg['window_minutes'],'calibration_source':a.calibration_from or 'fitted from input chronological calibration windows','limit_per_window':a.max_traces_per_window,'windows':{}}
        save_json(local/'config.json',cfg)
        for window in wins:
            f=feats.filter(F.col('window_id')==window)
            total=f.count()
            if a.max_traces_per_window:
                f=f.orderBy(F.xxhash64('trace_id'), 'trace_id').limit(a.max_traces_per_window)
            f=f.persist(StorageLevel.MEMORY_AND_DISK)
            ids=f.select('trace_id')
            es=edges.join(ids,'trace_id','left_semi').groupBy('trace_id').agg(F.sort_array(F.collect_set('edge_id')).alias('edge_ids'))
            calls=(records.join(ids.withColumnRenamed('trace_id','traceid'),'traceid','left_semi')
                   .groupBy('traceid').agg(F.collect_list(F.struct(*RAW_COLUMNS)).alias('calls')).withColumnRenamed('traceid','trace_id'))
            envelope=(f.join(es,'trace_id','left').join(calls,'trace_id','inner')
                      .withColumn('edge_ids',F.coalesce('edge_ids',F.array().cast('array<long>'))))
            n=f.count()
            if envelope.count()!=n: raise RuntimeError('Envelope count differs from selected input')
            (local/'schema.json').write_text(envelope.schema.json())
            payload=envelope.select('trace_id',F.to_json(F.struct(*envelope.columns)).alias('payload'))
            payload.write.mode('errorifexists').parquet(root+f'/replay/window={window}')
            # Local mirror lets the producer send from Parquet without occupying Spark executors.
            payload.write.mode('errorifexists').parquet((local/f'window={window}').resolve().as_uri())
            manifest['windows'][str(window)]={'traces':n,'original_traces':total}
            f.unpersist()
        save_json(local/'manifest.json',manifest)
        print(json.dumps(manifest,indent=2))
    finally: spark.stop()

if __name__=='__main__': main()
