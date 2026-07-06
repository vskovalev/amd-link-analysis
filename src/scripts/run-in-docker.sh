cd "$(dirname "$0")/../.."
docker start hadoop-spark-jupyter1-datanode-1 2>/dev/null || true
docker compose up -d
