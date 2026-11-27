import argparse, json, random, time
from datetime import datetime, timedelta, timezone
import pandas as pd
from kafka import KafkaProducer

p = argparse.ArgumentParser()
p.add_argument("--rate", type=float, default=50, help="flux par seconde")
p.add_argument("--speedup", type=float, default=1.0, help="1 s réelle = N s simulées")
p.add_argument("--late", type=float, default=0.05, help="part de retardataires")
p.add_argument("--max", type=int, default=0, help="nombre de flux (0 = tout, déconseillé)")
p.add_argument("--sources", type=int, default=50)
p.add_argument("--topic", default="network-flows")
a = p.parse_args()

df = pd.read_parquet("data/processed/flows_clean.parquet")
df = df.sample(n=a.max, random_state=42) if a.max else df.sample(frac=1, random_state=42)
df = df.reset_index(drop=True)
FEATURES = [c for c in df.columns if c not in ("Label", "is_attack")]

prod = KafkaProducer(
    bootstrap_servers="localhost:9094",
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: json.dumps(v, default=float).encode(),
    linger_ms=20)

t0 = time.time()
start = datetime.now(timezone.utc).replace(tzinfo=None)
n = 0
for rec, label in zip(df[FEATURES].to_dict("records"), df["Label"]):
    sim_now = start + timedelta(seconds=(time.time() - t0) * a.speedup)
    if random.random() < a.late:   # 80 % : 30 à 90 s de retard, 20 % : 5 à 10 min
        d = random.uniform(30, 90) if random.random() < 0.8 else random.uniform(300, 600)
        sim_now -= timedelta(seconds=d)
    if label != "Benign":
        source = f"host_{random.randint(1, 5):02d}"
    else:
        source = f"host_{random.randint(6, a.sources):02d}"
    rec["flow_id"] = f"f{n:09d}"
    rec["event_time"] = sim_now.isoformat(sep=" ", timespec="milliseconds")
    rec["source_id"] = source
    rec["true_label"] = label
    prod.send(a.topic, key=source, value=rec)
    n += 1
    ahead = n / a.rate - (time.time() - t0)
    if ahead > 0.001:
        time.sleep(ahead)
    if n % 1000 == 0:
        print(n, "messages envoyés", flush=True)
prod.flush()
print("terminé :", n)