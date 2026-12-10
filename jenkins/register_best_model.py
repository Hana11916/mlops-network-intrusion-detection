import argparse, json, os, shutil
import joblib, mlflow, mlflow.sklearn
from mlflow.tracking import MlflowClient

NAME = "ids-binaire"
ap = argparse.ArgumentParser(); ap.add_argument("--export-champion", action="store_true")
a = ap.parse_args()
c = MlflowClient()
os.makedirs("artifacts/jenkins", exist_ok=True)

def champion():
    try: return c.get_model_version_by_alias(NAME, "champion")
    except Exception: return None

if not a.export_champion:
    exp = mlflow.get_experiment_by_name("continuous_training_pipeline").experiment_id
    batch = os.environ["BUILD_NUMBER"]
    best = c.search_runs([exp], f"tags.ct_batch = '{batch}'", order_by=["metrics.val_pr_auc DESC"], max_results=1)[0]
    chall = best.data.metrics["val_pr_auc"]
    champ = champion()
    champ_score = c.get_run(champ.run_id).data.metrics.get("val_pr_auc", 0) if champ else -1
    margin = float(os.getenv("MIN_IMPROVEMENT", "0"))
    promoted = chall > champ_score + margin
    if promoted:
        mv = mlflow.register_model(f"runs:/{best.info.run_id}/model", NAME)
        c.set_registered_model_alias(NAME, "champion", mv.version)    # le code du streaming ne change pas
    json.dump({"promoted": promoted, "challenger": chall, "champion": champ_score},
              open("artifacts/jenkins/promotion.json", "w"), indent=2)
    print("promu" if promoted else "champion conservé")
else:
    mv = champion()
    model = mlflow.sklearn.load_model(f"models:/{NAME}@champion")
    thr = c.get_run(mv.run_id).data.metrics.get("val_best_threshold", 0.5)
    os.makedirs("artifacts", exist_ok=True)
    joblib.dump(model, "artifacts/model.pkl")
    shutil.copy("models/feature_columns.json", "artifacts/feature_columns.json")
    json.dump({"threshold": thr, "model": NAME, "version": mv.version}, open("artifacts/metadata.json", "w"))
