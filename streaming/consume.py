"""Consume Kafka with Spark Structured Streaming, then select on a sealed 5-minute window.

Native streaming Parquet sink + checkpoint stage all completed traces in HDFS.
The producer manifest is the window seal. Never apply a full-window byte budget
independently to microbatches. This is finite historical replay, not a late-event service.
"""
import argparse, hashlib, json, time
from pathlib import Path
import pandas as pd
from pyspark.sql import functions as F, types as T
from common import KAFKA, lab_path, local_path, spark_session, save_json, wait_workers
from replay import topic_name
from retention.scoring.importance import CalibrationTables, score_traces
from retention.selection.base import RunConfig, make_run_id, run_method
from retention.audit.verify import assert_complete
from retention.audit.schema import SCHEMA_VERSION
from retention.audit.writer import write_decisions
from retention.features.traces import record_bytes
from retention.ingest.calls import RAW_COLUMNS
from retention.evaluation.metrics import slow_call_recall, rare_pattern_coverage

FEATURES=['trace_id','window_id','earliest_ts','edge_fingerprint','max_valid_duration_ms','call_count','distinct_edges','max_fan_out','depth','logical_bytes']
AUDIT_DDL='trace_id string, window_id long, schema_version string, importance_score double, reason_codes array<string>, method string, budget double, seed int, selected boolean, selection_step string, est_trace_bytes long, processing_time_ms double, run_id string'


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--dataset',required=True);p.add_argument('--window',required=True,type=int);p.add_argument('--tag',required=True)
    p.add_argument('--method',choices=['M1','M2','M3','M4','M4B'],default='M4B');p.add_argument('--budget',type=float,default=.1)
    p.add_argument('--seed',type=int,default=0);p.add_argument('--workers',type=int,default=0)
    p.add_argument('--live',action='store_true',help='Start before producer; stop once manifest and all offsets are committed')
    p.add_argument('--timeout',type=int,default=1200);p.add_argument('--max-offsets',type=int,default=1000)
    p.add_argument('--commit',default=None,help='Actual source commit if running from a ZIP')
    a=p.parse_args()
    if not 0<a.budget<=1 or a.max_offsets<1: raise ValueError('Invalid budget or max offsets')
    local=local_path(a.dataset); topic=topic_name(a.dataset,a.window,a.tag)
    seal=local/f'{topic}.replay.json'; startfile=local/f'{topic}.consume-started'
    if not a.live and not seal.exists(): raise FileNotFoundError('Replay first, or use --live')
    startfile.touch(exist_ok=False)
    cfg=json.loads((local/'config.json').read_text());cal=CalibrationTables.load(local/'calibration')
    if a.window in cal.window_ids: raise ValueError('Calibration window cannot be evaluated')
    schema=T.StructType.fromJson(json.loads((local/'schema.json').read_text()))
    if a.workers: wait_workers(a.workers)
    spark=spark_session('TraceKeep streaming '+topic,a.workers,True)
    root=lab_path(a.dataset)+'/stream/'+topic
    q=None
    try:
        stream=(spark.readStream.format('kafka').option('kafka.bootstrap.servers',KAFKA)
                .option('subscribe',topic).option('startingOffsets','earliest').option('failOnDataLoss','true')
                .option('maxOffsetsPerTrigger',a.max_offsets).option('kafka.max.partition.fetch.bytes',18874368)
                .option('kafka.fetch.max.bytes',33554432).load()
                .selectExpr('CAST(key AS STRING) AS trace_key','CAST(value AS STRING) AS payload','partition','offset','CAST(timestamp AS DOUBLE) * 1000 AS sent_ms'))
        writer=stream.writeStream.format('parquet').outputMode('append').option('path',root+'/received').option('checkpointLocation',root+'/checkpoint')
        t0=time.perf_counter(); q=(writer.trigger(processingTime='2 seconds') if a.live else writer.trigger(availableNow=True)).start()
        if a.live:
            seen={}; deadline=time.monotonic()+a.timeout
            while time.monotonic()<deadline:
                if not q.isActive: raise RuntimeError(f'Stream stopped early: {q.exception()}')
                for progress in q.recentProgress: seen[progress['batchId']]=progress['numInputRows']
                if seal.exists() and sum(seen.values())>=json.loads(seal.read_text())['expected']: break
                time.sleep(.5)
            else: raise TimeoutError('Producer seal or expected offsets not reached')
            q.stop()
        elif not q.awaitTermination(a.timeout):
            q.stop();raise TimeoutError('Bounded streaming query timed out')
        stream_s=time.perf_counter()-t0
        replay=json.loads(seal.read_text()); expected=replay['expected']
        received=spark.read.parquet(root+'/received')
        parsed=received.withColumn('trace',F.from_json('payload',schema)).select('trace_key','partition','offset','sent_ms','trace.*').cache()
        if parsed.filter(F.col('trace_id').isNull() | (F.col('trace_id')!=F.col('trace_key')) | (F.col('window_id')!=a.window) | F.col('calls').isNull()).count():
            raise ValueError('Invalid trace envelope or mixed windows')
        meta=parsed.select('trace_id','partition','offset','sent_ms').toPandas()
        if len(meta)!=expected or meta.trace_id.nunique()!=expected or meta[['partition','offset']].duplicated().any(): raise ValueError('Lost or duplicated trace messages')
        if hashlib.sha256('\n'.join(sorted(meta.trace_id)).encode()).hexdigest()!=replay['trace_id_digest']: raise ValueError('Replay identity mismatch')
        feats=parsed.select(*FEATURES).toPandas()
        edges=parsed.select('trace_id',F.explode('edge_ids').alias('edge_id')).toPandas()
        held=score_traces(feats,edges,cal,weights=cfg['importance_weights']);held['is_slow']=held.slow_call;held['is_rare']=held.rare_pattern
        run_id=make_run_id({**cfg,'stream_topic':topic,'method':a.method,'budget':a.budget,'seed':a.seed},commit=a.commit)
        params={'mix':cfg['methods']['hybrid' if a.method=='M3' else 'importance']} if a.method in ('M3','M4','M4B') else {}
        d=run_method(held,RunConfig(a.method,a.budget,a.seed,run_id,SCHEMA_VERSION,params));assert_complete(d,held.trace_id)
        ids=d.loc[d.selected,'trace_id'].tolist()
        keep=spark.createDataFrame([(x,) for x in ids],'trace_id string')
        calls=parsed.join(keep,'trace_id','left_semi').select(F.explode('calls').alias('c')).select('c.*').select(*RAW_COLUMNS)
        actual=calls.groupBy('traceid').agg(F.sum(record_bytes()).alias('bytes')).toPandas().set_index('traceid').bytes
        want=d[d.selected].set_index('trace_id').est_trace_bytes
        if set(actual.index)!=set(want.index) or not actual.reindex(want.index).eq(want).all(): raise ValueError('Retained full-call bytes do not match selection')
        calls.write.mode('errorifexists').option('compression','snappy').parquet(root+'/retained_calls')
        audit_local=write_decisions(d,local/'audit')
        # Arrow's local file is the existing repository audit format; publish identical records into HDFS.
        spark.read.parquet(audit_local.resolve().as_uri()).select(*[f.strip().split()[0] for f in AUDIT_DDL.split(',')]).write.mode('errorifexists').parquet(root+'/audit')
        if spark.read.parquet(root+'/audit').count()!=expected: raise RuntimeError('HDFS audit count mismatch')
        finished=time.time()*1000
        kept=d[d.selected].trace_id
        result=dict(dataset=a.dataset,topic=topic,window_id=a.window,run_id=run_id,method=a.method,budget=a.budget,seed=a.seed,
                    requested_replay_rate=replay['requested_rate'],actual_replay_rate=replay['actual_rate'],input_traces=expected,retained_traces=len(ids),
                    retained_logical_bytes=int(want.sum()),total_logical_bytes=int(d.est_trace_bytes.sum()),
                    slow_recall=slow_call_recall(held,kept),rare_pattern_coverage=rare_pattern_coverage(held,kept)['coverage'],
                    stream_runtime_s=stream_s,consumer_traces_per_s=expected/stream_s,window_close_to_output_s=(finished-replay['window_close_ms'])/1000,
                    p95_send_to_window_output_s=float(((finished-meta.sent_ms)/1000).quantile(.95)),audit_ok=True,mode='live' if a.live else 'availableNow',workers=a.workers)
        save_json(local/f'{topic}.result.json',result);pd.DataFrame([result]).to_csv(local/f'{topic}.result.csv',index=False)
        print(json.dumps(result,indent=2));print('HDFS output:',root)
    finally:
        if q is not None and q.isActive:q.stop()
        spark.stop()

if __name__=='__main__': main()
