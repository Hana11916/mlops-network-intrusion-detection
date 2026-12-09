import json, os, sys
import joblib, pandas as pd

MIN_RECALL = float(os.getenv("MIN_RECALL", "0.85"))     # au moins 85 % des attaques détectées
MAX_FP = int(os.getenv("MAX_FALSE_POSITIVES", "3"))     # au plus 3 fausses alertes sur 30

def run():
    feats = json.load(open("artifacts/feature_columns.json"))
    thr = json.load(open("artifacts/metadata.json")).get("threshold", 0.5)
    thr = float(os.getenv("IDS_THRESHOLD", thr))          # même règle que l'API
    model = joblib.load("artifacts/model.pkl")
    df = pd.read_parquet("test/scenario_sample.parquet")
    df["proba"] = model.predict_proba(df[feats].astype("float32"))[:, 1]
    df["pred"] = (df.proba >= thr).astype(int)
    att, ben = df[df.is_attack == 1], df[df.is_attack == 0]
    recall, fp = att.pred.mean(), int(ben.pred.sum())
    os.makedirs("artifacts/jenkins", exist_ok=True)
    df[["Label", "proba", "pred"]].to_json("artifacts/jenkins/scenario_test.json", orient="records", indent=1)
    print(f"{int(att.pred.sum())}/{len(att)} attaques détectées (rappel {recall:.2f}), {fp} faux positifs")
    print(att.groupby("Label").pred.mean().round(2))     # le rappel PAR type d'attaque
    return recall >= MIN_RECALL and fp <= MAX_FP

def test_scenario():
    import pytest
    if not os.path.exists("artifacts/model.pkl"):
        pytest.skip("modèle absent")
    assert run()

if __name__ == "__main__":
        sys.exit(0 if run() else 1)
