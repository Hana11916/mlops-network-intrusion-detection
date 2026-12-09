import json, os
import pandas as pd
from scipy.stats import ks_2samp
MONITORED = ["Flow Duration", "Total Fwd Packets", "Flow Bytes/s",
             "Flow Packets/s", "Packet Length Mean", "Flow IAT Mean"]   # adaptez aux vrais noms
THRESHOLD = float(os.getenv("DRIFT_THRESHOLD", "0.3"))      # dérive si > 30 % des features dérivent

ref = pd.read_parquet("data/processed/flows_clean.parquet", columns=MONITORED).sample(50_000, random_state=1)
new = pd.read_parquet("data/new/new_data.parquet", columns=MONITORED)

drifted = []
for c in MONITORED:
    stat, p = ks_2samp(ref[c], new[c])
    # avec beaucoup de lignes, p est toujours minuscule : on exige aussi un écart réel (stat > 0.1)
    if p < 0.01 and stat > 0.1:
        drifted.append(c)

score = len(drifted) / len(MONITORED)
detected = score > THRESHOLD
os.makedirs("artifacts/jenkins", exist_ok=True)
open("artifacts/jenkins/drift_result.txt", "w").write(str(detected).lower())
json.dump({"drift_detected": detected, "score": score, "n_drifted": len(drifted),
           "drifted": drifted, "threshold": THRESHOLD},
          open("artifacts/jenkins/drift_summary.json", "w"), indent=2)
print(f"dérive={detected} score={score:.2f} features={drifted}")

# Rapport HTML interactif Evidently (bonus visuel pour le rapport)
try:
    from evidently import Report
    from evidently.presets import DataDriftPreset
    Report([DataDriftPreset()]).run(new, ref).save_html("artifacts/jenkins/drift_report.html")
except Exception as e:
    print("rapport Evidently non généré :", e)
