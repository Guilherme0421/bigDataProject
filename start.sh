#!/bin/bash
docker network create mybridge 2>/dev/null

for svc in minio kafka spark postgres airflow streamlit; do
    docker compose -f "$svc/docker-compose.yml" up -d
done

docker ps

cat <<EOF

MinIO     http://localhost:9001
Kafka UI  http://localhost:8083
Jupyter   http://localhost:8889
Airflow   http://localhost:8080
pgAdmin   http://localhost:5050
Streamlit http://localhost:8501
EOF