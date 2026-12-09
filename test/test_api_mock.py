import numpy as np
from unittest.mock import MagicMock
from fastapi.testclient import TestClient
import main

FEATS = ["f1", "f2"]

def fake_model(p_attack):
    m = MagicMock()
    m.predict_proba.return_value = np.array([[1 - p_attack, p_attack]])  # [P(normal), P(attaque)]
    return m

def setup(p, threshold=0.5):
    main.MODEL, main.FEATURES, main.THRESHOLD = fake_model(p), FEATS, threshold
    main.ADMIN_TOKEN = ""
    return TestClient(main.app)

def test_live():
    assert setup(0.1).get("/live").status_code == 200

def test_health_503_sans_modele():
    c = TestClient(main.app); main.MODEL = None
    assert c.get("/health").status_code == 503

def test_predict_attaque():
    r = setup(0.9).post("/predict", json={"f1": 1, "f2": 2})
    assert r.status_code == 200 and r.json()["prediction"] == 1

def test_predict_normal():
    assert setup(0.1).post("/predict", json={"f1": 1, "f2": 2}).json()["prediction"] == 0

def test_seuil_respecte():
    # même probabilité 0.6 : attaque au seuil 0.5, normal au seuil 0.7
    assert setup(0.6, 0.5).post("/predict", json={"f1": 1, "f2": 2}).json()["prediction"] == 1
    assert setup(0.6, 0.7).post("/predict", json={"f1": 1, "f2": 2}).json()["prediction"] == 0

def test_colonne_manquante_422():
    assert setup(0.9).post("/predict", json={"f1": 1}).status_code == 422

def test_jeton_drift():
    c = setup(0.1); main.ADMIN_TOKEN = "secret"
    assert c.post("/update-drift-metrics", json={"drift_detected": True}).status_code == 401
    ok = c.post("/update-drift-metrics", json={"drift_detected": True, "score": 0.5},
                headers={"X-Admin-Token": "secret"})
    assert ok.status_code == 200
    main.ADMIN_TOKEN = ""

def test_metrics_exposees():
    assert "ids_predictions_total" in setup(0.1).get("/metrics").text
