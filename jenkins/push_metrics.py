# jenkins/push_metrics.py : envoie le statut du build à Prometheus (via Pushgateway)
import os, sys, requests
status = sys.argv[1]                                    # 1 = succès, 0 = échec
url = os.environ["PUSHGATEWAY_URL"] + "/metrics/job/ids_ml_pipeline"
requests.post(url, data=f"ids_ci_build_status {status}\n")
