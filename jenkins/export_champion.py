from dotenv import load_dotenv
load_dotenv()
import json, os, shutil, joblib, mlflow, mlflow.sklearn

NAME = "ids-binaire"
model = mlflow.sklearn.load_model(f"models:/{NAME}@champion")   # lit le modèle "champion" sur DagsHub
os.makedirs("artifacts", exist_ok=True)
joblib.dump(model, "artifacts/model.pkl")                       # le modèle, en fichier
shutil.copy("models/feature_columns.json", "artifacts/feature_columns.json")  # l'ORDRE des colonnes
json.dump({"threshold": 0.5, "model": NAME}, open("artifacts/metadata.json", "w"))
print("export OK")
