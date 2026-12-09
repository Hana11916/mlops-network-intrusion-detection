import json, os, time
from collections import deque
import joblib, pandas as pd
from fastapi import FastAPI, Header, HTTPException
from prometheus_client import Counter, Gauge, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.responses import Response

ARTIFACTS = os.getenv("ARTIFACTS_DIR", "artifacts")
ADMIN_TOKEN = os.getenv("API_ADMIN_TOKEN", "")      # vide = pas de protection

# État en mémoire (un redémarrage l'efface, comme chez le prof)
MODEL, FEATURES, THRESHOLD, META = None, [], 0.5, {}
DRIFT = {"drift_detected": False, "score": 0.0, "n_drifted": 0}
RECENT = deque(maxlen=1000)                         # 1000 dernières décisions

# Métriques Prometheus : ce que Prometheus ira lire sur /metrics
PRED = Counter("ids_predictions_total", "Prédictions", ["label"])
ATTACK_RATE = Gauge("ids_attack_rate_current", "Taux d'attaques sur les 1000 dernières prédictions")
DRIFT_DETECTED = Gauge("ids_drift_detected", "1 si dérive détectée")
DRIFT_SCORE = Gauge("ids_drift_score", "Part des features qui dérivent")
MODEL_LOADED = Gauge("ids_model_loaded", "1 si modèle chargé")
LAT = Histogram("ids_predict_latency_seconds", "Latence de /predict")

def load_artifacts():
    global MODEL, FEATURES, THRESHOLD, META
    MODEL = joblib.load(f"{ARTIFACTS}/model.pkl")
    FEATURES = json.load(open(f"{ARTIFACTS}/feature_columns.json"))
    p = f"{ARTIFACTS}/metadata.json"
    META = json.load(open(p)) if os.path.exists(p) else {}
    # priorité : variable d'environnement > metadata.json > 0.5
    THRESHOLD = float(os.getenv("IDS_THRESHOLD", META.get("threshold", 0.5)))
    MODEL_LOADED.set(1)

app = FastAPI(title="IDS API")

@app.on_event("startup")
def startup():
    try:
        load_artifacts()
    except Exception as e:                          # l'API démarre quand même, /health dira 503
        print("modèle non chargé :", e)

def check_token(tok):
    if ADMIN_TOKEN and tok != ADMIN_TOKEN:
        raise HTTPException(401, "jeton invalide")

@app.get("/live")                                    # "le process tourne"
def live(): return {"status": "alive"}

@app.get("/health")                                  # "je suis prête à prédire"
def health():
    if MODEL is None:
        raise HTTPException(503, "modèle non chargé")
    return {"status": "ok"}

@app.get("/model-info")
def model_info(): return {**META, "threshold": THRESHOLD, "n_features": len(FEATURES)}

@app.post("/predict")
def predict(flow: dict):
    if MODEL is None:
        raise HTTPException(503, "modèle non chargé")
    missing = [c for c in FEATURES if c not in flow]
    if missing:
        raise HTTPException(422, f"colonnes manquantes : {missing[:5]}")
    t0 = time.time()
    X = pd.DataFrame([flow])[FEATURES].astype("float32")   # ordre des colonnes IMPOSÉ
    proba = float(MODEL.predict_proba(X)[0, 1])
    pred = int(proba >= THRESHOLD)
    PRED.labels("attack" if pred else "benign").inc()
    RECENT.append(pred)
    ATTACK_RATE.set(sum(RECENT) / len(RECENT))
    LAT.observe(time.time() - t0)
    return {"prediction": pred, "proba": proba, "threshold": THRESHOLD}

@app.post("/update-drift-metrics")
def update_drift(body: dict, x_admin_token: str = Header(default="")):
    check_token(x_admin_token)
    DRIFT.update(body)
    DRIFT_DETECTED.set(1 if body.get("drift_detected") else 0)
    DRIFT_SCORE.set(float(body.get("score", 0)))
    return DRIFT

@app.get("/drift-status")
def drift_status(): return DRIFT

@app.get("/metrics")
def metrics(): return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
