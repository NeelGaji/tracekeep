"""Freeze identical input rows once so local/2/4-worker runs use the same workloads."""
import argparse
from pyspark.sql import functions as F
from common import lab_path, spark_session
from retention.ingest.calls import read_raw


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--dataset',required=True);p.add_argument('--raw',required=True)
    p.add_argument('--sizes',type=int,nargs='+',default=[1000000,5000000,10000000]);a=p.parse_args()
    spark=spark_session('TraceKeep freeze benchmark inputs')
    try:
        raw=read_raw(spark,a.raw)
        for n in a.sizes:
            if n<=0: raise ValueError('Positive workload size required')
            dest=f'{lab_path(a.dataset)}/workloads/n{n}'
            raw.limit(n).repartition(16).write.mode('errorifexists').option('header',True).csv(dest)
            actual=read_raw(spark,dest).count()
            if actual!=n: raise ValueError(f'Input had fewer than {n} rows: {actual}')
            print(f'Frozen {actual:,} rows at {dest}',flush=True)
    finally:spark.stop()

if __name__=='__main__':main()
