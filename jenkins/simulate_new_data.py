import numpy as np, pandas as pd
rng = np.random.default_rng(7)
df = pd.read_parquet("data/processed/flows_clean.parquet").sample(50_000, random_state=7).copy()

# On simule un réseau plus chargé : débits et paquets multipliés
for col, lo, hi in [("Flow Bytes/s", 5, 15), ("Flow Packets/s", 3, 8), ("Total Fwd Packets", 3, 8)]:
    if col in df.columns:
        df[col] = df[col] * rng.uniform(lo, hi, len(df))
df.to_parquet("data/new/new_data.parquet")
print("new_data :", df.shape)
