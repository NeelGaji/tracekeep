"""Small synthetic input only for infrastructure smoke testing; not research results."""
import csv
from pathlib import Path
import random

p = Path('data/sample/streaming/smoke.csv')
p.parent.mkdir(parents=True, exist_ok=True)
rng = random.Random(42)
with p.open('w', newline='') as f:
    w = csv.writer(f)
    w.writerow(['traceid','timestamp','rpcid','um','rpctype','dm','interface','rt'])
    for window in range(3):
        for i in range(120):
            n = rng.randint(1, 8)
            for j in range(n):
                w.writerow([f'smoke-{window}-{i}', window*300000+i*100+j, f'0.{j+1}',
                            f'svc-{j%4}', 'db', f'svc-{(j+i)%12 + (20 if window and i%17==0 else 0)}',
                            'test', rng.randint(1,500) * (5 if i%19==0 else 1)])
print(p)
