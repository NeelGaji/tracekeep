# Run from repository root in Windows PowerShell. Requires Docker Desktop in Linux mode.
$ErrorActionPreference = 'Stop'
$compose = 'streaming/compose.yaml'
function Run-Docker {
    & docker @args
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed (exit $LASTEXITCODE). Check the error above." }
}
if (!(Test-Path 'src/retention') -or !(Test-Path $compose)) { throw 'Open PowerShell in the TraceKeep repository root first.' }
$dataset = 'smoke-' + (Get-Date -Format 'yyyyMMdd-HHmmss')
Run-Docker compose -f $compose up -d --build --scale datanode=2 --scale worker=1
Run-Docker compose -f $compose exec -T namenode /opt/hadoop/bin/hdfs dfsadmin -safemode wait
Run-Docker compose -f $compose exec -T namenode /opt/hadoop/bin/hdfs dfsadmin -report
Run-Docker compose -f $compose exec -T runner python3 streaming/make_smoke.py
Run-Docker compose -f $compose exec -T namenode /opt/hadoop/bin/hdfs dfs -mkdir -p "/tracekeep/$dataset/raw"
Run-Docker compose -f $compose exec -T namenode /opt/hadoop/bin/hdfs dfs -put /workspace/data/sample/streaming/smoke.csv "/tracekeep/$dataset/raw/"
Run-Docker compose -f $compose exec -T runner /opt/spark/bin/spark-submit --driver-memory 2g streaming/prepare.py --dataset $dataset --raw "hdfs://namenode:8020/tracekeep/$dataset/raw/*.csv" --max-traces-per-window 0
# First Kafka access can take a little time while KRaft starts. The manifest is only written after acknowledged delivery.
Run-Docker compose -f $compose exec -T runner python3 streaming/replay.py --dataset $dataset --window 1 --tag test --rate 100
Run-Docker compose -f $compose exec -T runner /opt/spark/bin/spark-submit --driver-memory 2g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 streaming/consume.py --dataset $dataset --window 1 --tag test --workers 1
Run-Docker compose -f $compose exec -T namenode /opt/hadoop/bin/hdfs dfs -ls -R "/tracekeep/$dataset/stream"
Write-Host "Smoke test complete. SYNTHETIC outputs: data/sample/streaming/$dataset" -ForegroundColor Green
