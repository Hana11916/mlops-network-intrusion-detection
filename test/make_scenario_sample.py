import pandas as pd
df = pd.read_parquet("data/processed/flows_clean.parquet")
parts = [g.sample(min(len(g), 3), random_state=42) for _, g in df[df.is_attack == 1].groupby("Label")]
parts.append(df[df.is_attack == 0].sample(30, random_state=42))   # 30 flux normaux
pd.concat(parts).to_parquet("test/scenario_sample.parquet")
print(pd.concat(parts).Label.value_counts())
