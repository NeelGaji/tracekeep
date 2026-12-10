"""Replay completed trace envelopes from Parquet into a fresh Kafka topic."""
import argparse, hashlib, json, time
from pathlib import Path
import pyarrow.parquet as pq
from confluent_kafka import Producer, Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from common import KAFKA, local_path, save_json


def topic_name(dataset,window,tag):
    name=f'tracekeep-{dataset}-w{window}-{tag}'
    if not tag or not all(c.isalnum() or c in '-_' for c in tag) or len(name)>249:
        raise ValueError('Use a short unique alphanumeric tag (hyphen/underscore allowed).')
    return name


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--dataset',required=True);p.add_argument('--window',required=True,type=int)
    p.add_argument('--tag',required=True);p.add_argument('--rate',type=float,default=100)
    p.add_argument('--init-only',action='store_true');a=p.parse_args()
    if a.rate<0: raise ValueError('Rate must be nonnegative; 0 = unlimited')
    local=local_path(a.dataset); topic=topic_name(a.dataset,a.window,a.tag)
    manifest=json.loads((local/'manifest.json').read_text())
    expected=manifest['windows'][str(a.window)]['traces']
    admin=AdminClient({'bootstrap.servers':KAFKA})
    topics=admin.list_topics(timeout=30).topics
    if topic not in topics:
        admin.create_topics([NewTopic(topic,1,1,config={'max.message.bytes':'16777216'})])[topic].result(30)
    if a.init_only:
        print('Topic ready:',topic);return
    out=local/f'{topic}.replay.json'
    started=local/f'{topic}.started'
    if out.exists() or started.exists(): raise FileExistsError('Choose a fresh tag; do not reuse a replay topic.')
    # An interrupted replay cannot be silently resumed or mixed with another one.
    probe=Consumer({'bootstrap.servers':KAFKA,'group.id':f'{topic}-probe','enable.auto.commit':False})
    try:
        low,high=probe.get_watermark_offsets(TopicPartition(topic,0),timeout=30,cached=False)
        if low!=0 or high!=0: raise ValueError('Topic is not empty; choose a fresh tag')
    finally: probe.close()
    started.touch(exist_ok=False)
    producer=Producer({'bootstrap.servers':KAFKA,'enable.idempotence':True,'acks':'all',
                       'message.max.bytes':16777216,'compression.type':'lz4'})
    errors=[]; ids=[]; acked=0
    def delivered(err,msg):
        nonlocal acked
        if err: errors.append(str(err))
        else: acked+=1
    t0=time.monotonic(); first_ms=int(time.time()*1000)
    for file in sorted((local/f'window={a.window}').glob('*.parquet')):
        for batch in pq.ParquetFile(file).iter_batches(batch_size=128,columns=['trace_id','payload']):
            for row in batch.to_pylist():
                if a.rate: time.sleep(max(0,t0+len(ids)/a.rate-time.monotonic()))
                payload=row['payload'].encode(); key=row['trace_id'].encode()
                if len(payload)+len(key)>15*1024*1024: raise ValueError('Trace message exceeds lab limit; use a different slice or larger broker/connector limits.')
                while True:
                    try:
                        producer.produce(topic,key=key,value=payload,timestamp=int(time.time()*1000),on_delivery=delivered);break
                    except BufferError: producer.poll(0.2)
                ids.append(row['trace_id']);producer.poll(0)
                if errors: raise RuntimeError(errors)
    outstanding=producer.flush(120)
    if outstanding or errors or acked!=expected or len(set(ids))!=expected or len(ids)!=expected:
        raise RuntimeError(f'Replay failed: acked={acked}, expected={expected}, outstanding={outstanding}, errors={errors[:3]}')
    end=time.time()*1000; elapsed=time.monotonic()-t0
    report=dict(topic=topic,dataset=a.dataset,window=a.window,tag=a.tag,expected=expected,acked=acked,
                requested_rate=a.rate,actual_rate=acked/elapsed,producer_elapsed_s=elapsed,
                first_send_ms=first_ms,window_close_ms=end,
                trace_id_digest=hashlib.sha256('\n'.join(sorted(ids)).encode()).hexdigest())
    save_json(out,report);print(json.dumps(report,indent=2))

if __name__=='__main__': main()
