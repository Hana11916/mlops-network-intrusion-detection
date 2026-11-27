docker compose exec -T postgres psql -U ids -d ids -c "TRUNCATE flow_predictions, flow_predictions_naive, attack_windows, alerts;"
foreach ($name in @("network-flows","predictions","alerts","rejects")) {
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic $name 2>$null
}
Start-Sleep -Seconds 5
if (Test-Path checkpoints) { Remove-Item -Recurse -Force checkpoints }
New-Item -ItemType Directory checkpoints | Out-Null
powershell -ExecutionPolicy Bypass -File scripts\start.ps1