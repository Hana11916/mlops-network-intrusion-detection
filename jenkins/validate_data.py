import json, os, sys
import numpy as np
import pandas as pd

MIN_ROWS = int(os.getenv("MIN_NEW_ROWS", "1000"))

def validate(df, features, min_rows=MIN_ROWS):
    """Retourne (ok, liste_des_problèmes)."""
    problems = []
    if len(df) < min_rows:
         problems.append(f"trop peu de lignes : {len(df)} < {min_rows}")
    missing = [c for c in features if c not in df.columns]
    if missing:
        problems.append(f"colonnes manquantes : {missing[:5]}")
        return False, problems                       # inutile de continuer
    X = df[features]
    if np.isinf(X.to_numpy(dtype="float64")).any():
        problems.append("valeurs infinies présentes")
    if X.isna().mean().max() > 0.05:
        problems.append("plus de 5 % de valeurs nulles dans une colonne")
    if "is_attack" in df.columns and not set(df["is_attack"].unique()) <= {0, 1}:
        problems.append("is_attack doit valoir 0 ou 1")
    return len(problems) == 0, problems

if __name__ == "__main__":
    feats = json.load(open("models/feature_columns.json"))
    df = pd.read_parquet(os.getenv("NEW_DATA", "data/new/new_data.parquet"))
    ok, problems = validate(df, feats)
    os.makedirs("artifacts/jenkins", exist_ok=True)
    json.dump({"valid": ok, "problems": problems, "rows": len(df)},
              open("artifacts/jenkins/data_validation.json", "w"), indent=2)
    print("valide" if ok else f"REJETÉ : {problems}")
    sys.exit(0 if ok else 1)          # code 1 = Jenkins passe en rouge
