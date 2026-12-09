import json, os, requests
s = json.load(open("artifacts/jenkins/drift_summary.json"))
h = {"X-Admin-Token": os.environ["API_ADMIN_TOKEN"]} if os.getenv("API_ADMIN_TOKEN") else {}
r = requests.post(os.environ["API_URL"] + "/update-drift-metrics", json=s, headers=h)
print(r.status_code, r.text)
