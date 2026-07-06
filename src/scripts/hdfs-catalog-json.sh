# 2 Data in HDFS: script jupyter/hdfs-catalog-csv.sh or hdfs dfs -put -> /user/arxiv/.
ARXIV_JSON="arxiv/arxiv-metadata-oai-snapshot.json"
docker start hadoop-spark-jupyter1-datanode-1 2>/dev/null || true
docker exec namenode hdfs dfs -mkdir -p /user/arxiv
docker exec namenode hdfs dfs -ls /
curl -L -o "arxiv.zip" \
https://www.kaggle.com/api/v1/datasets/download/Cornell-University/arxiv
unzip -o "arxiv.zip" -d "arxiv"
rm -f "arxiv.zip"
docker cp "$ARXIV_JSON" namenode:/tmp/arxiv-metadata-oai-snapshot.json
docker exec namenode hdfs dfs -put -f \
  /tmp/arxiv-metadata-oai-snapshot.json \
  /user/arxiv/arxiv-metadata-oai-snapshot.json
docker exec namenode hdfs dfs -du -h /user/arxiv
docker exec namenode hdfs dfs -cat /user/arxiv/arxiv-metadata-oai-snapshot.json | head -1
docker exec namenode rm /tmp/arxiv-metadata-oai-snapshot.json
rm -rf "arxiv"