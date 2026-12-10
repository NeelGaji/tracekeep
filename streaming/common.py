"""Common local-lab configuration; all HDFS and Kafka access stays inside Docker."""
from pathlib import Path
import json
import time
import urllib.request

HDFS = 'hdfs://namenode:8020/tracekeep'
KAFKA = 'kafka:9092'
LOCAL = Path('data/sample/streaming')


def lab_path(dataset):
    if not dataset or not all(c.isalnum() or c in '-_' for c in dataset):
        raise ValueError('Use an alphanumeric dataset label with optional hyphen/underscore.')
    return f'{HDFS}/{dataset}'


def local_path(dataset):
    lab_path(dataset)
    p = LOCAL / dataset
    p.mkdir(parents=True, exist_ok=True)
    return p


def spark_session(name, workers=0, streaming=False):
    from pyspark.sql import SparkSession
    master = 'spark://master:7077' if workers else 'local[2]'
    b = (SparkSession.builder.appName(name).master(master)
         .config('spark.driver.host','runner').config('spark.driver.bindAddress','0.0.0.0')
         .config('spark.sql.shuffle.partitions','16').config('spark.hadoop.dfs.replication','2')
         .config('spark.executor.cores','1').config('spark.executor.memory','1g')
         .config('spark.sql.session.timeZone','UTC').config('spark.ui.enabled','true'))
    if workers:
        b = b.config('spark.cores.max',str(workers)).config('spark.scheduler.minRegisteredResourcesRatio','1.0')
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel('WARN')
    return spark


def alive_workers():
    with urllib.request.urlopen('http://master:8080/json/', timeout=5) as f:
        return sum(w['state']=='ALIVE' for w in json.load(f)['workers'])


def wait_workers(n):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            if alive_workers() == n:
                return
        except OSError:
            pass
        time.sleep(2)
    raise RuntimeError(f'Expected {n} alive standalone Spark workers; check the master UI.')


def save_json(path, obj):
    path = Path(path)
    temp = path.with_suffix(path.suffix+'.tmp')
    temp.write_text(json.dumps(obj, indent=2))
    temp.replace(path)
