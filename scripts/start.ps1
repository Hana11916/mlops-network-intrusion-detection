docker compose up -d
Start-Sleep -Seconds 15
$topics = @{ "network-flows" = 3; "predictions" = 3; "alerts" = 1; "rejects" = 1 }
foreach ($name in $topics.Keys) {
  $n = $topics[$name]
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic $name --partitions $n --replication-factor 1
}
Get-Content streaming\sql\init.sql | docker compose exec -T postgres psql -U ids -d ids
docker compose ps