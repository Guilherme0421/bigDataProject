#!/bin/bash

for svc in streamlit airflow postgres spark kafka minio; do
    docker compose -f "$svc/docker-compose.yml" stop
done

docker ps

cat << EOF
Os Serviços foram interrompidos.
EOF