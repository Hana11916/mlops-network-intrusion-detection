import os, json, uuid
import joblib, mlflow, mlflow.sklearn, pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import average_precision_score, precision_recall_curve
from sklearn.model_selection import train_test_split
from lightgbm import LGBMClassifier
from xgboost import XGBClassifier

BATCH = os.getenv("BUILD_NUMBER", uuid.uuid4().hex[:6])
FEATS = json.load(open("models/feature_columns.json"))
df = pd.read_parquet("data/processed/flows_clean.parquet")
if os.path.exists("data/new/new_data.parquet"):
    df = pd.concat([df, pd.read_parquet("data/new/new_data.parquet")])   # nouveau lot ÉTIQUETÉ
df = df.sample(min(len(df), 500_000), random_state=1)                    # sous-échantillon : un build doit rester rapide
tr, va = train_test_split(df, test_size=0.2, stratify=df.is_attack, random_state=1)

models = {
    "lightgbm": LGBMClassifier(n_estimators=300, class_weight="balanced", verbose=-1),
    "random_forest": RandomForestClassifier(n_estimators=100, class_weight="balanced", n_jobs=-1),
    "xgboost": XGBClassifier(n_estimators=300, eval_metric="logloss"),
}
mlflow.set_experiment("continuous_training_pipeline")
for name, m in models.items():
    with mlflow.start_run(run_name=name):
        m.fit(tr[FEATS].astype("float32"), tr.is_attack)
        p = m.predict_proba(va[FEATS].astype("float32"))[:, 1]
        pr, rc, th = precision_recall_curve(va.is_attack, p)
        f1 = 2 * pr * rc / (pr + rc + 1e-9)
        mlflow.set_tags({"ct_batch": BATCH, "task": "binary"})
        mlflow.log_param("model", name)
        mlflow.log_metrics({"val_pr_auc": average_precision_score(va.is_attack, p),
                            "val_best_threshold": float(th[max(0, f1[:-1].argmax())])})
        mlflow.sklearn.log_model(m, "model")
