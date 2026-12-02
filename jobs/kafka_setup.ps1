param(
  [string]$BrokerContainer = "broker",
  [string]$Topic = "github-events",
  [int]$Partitions = 3
)

docker compose exec $BrokerContainer kafka-topics --bootstrap-server localhost:9092 `
  --create --if-not-exists --topic $Topic --partitions $Partitions --replication-factor 1
