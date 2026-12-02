# Manual de instalação

**Requisitos:** Docker com Compose v2, cerca de 8 GB de RAM livres e internet no primeiro build. Se o seu usuário não estiver no grupo `docker`, use `sudo` nos comandos.

## Primeira instalação

Execute a partir da raiz do repositório.

**1. Rede**

```bash
docker network create mybridge
```

**2. MinIO**

```bash
cd minio && docker compose up -d && cd ..
```

Em seguida, prepare os dados no console (http://localhost:9001, usuário e senha `minioadmin`):

1. Crie o bucket `air-quality`.
2. Envie o arquivo `pipeline/airquality.csv` para `raw/airquality.csv`.

**3. Kafka**

```bash
cd kafka && docker compose up -d && cd ..
```

**4. Spark**

```bash
cd spark && ./permissions.sh && docker compose up -d --build && cd ..
```

**5. PostgreSQL**

```bash
cd postgres && docker compose up -d && cd ..
```

**6. Airflow**

Os comandos abaixo só são necessários na primeira vez:

```bash
cd airflow && chmod +x *.sh && sudo ./pre-setup.sh && sudo ./post-setup.sh
```

```bash
sudo chown -R $USER:$USER docker-compose.yml fernet_key.txt dags plugins
```

Depois, construa a imagem e suba o Airflow:

```bash
docker compose up -d --build && cd ..
```

**7. Streamlit**

```bash
cd streamlit && docker compose up -d --build && cd ..
```

## Dia a dia

```bash
./start.sh
```

```bash
./stop.sh
```

O `stop.sh` usa `docker compose stop`, que preserva os dados. Evite `docker compose down` no Kafka, porque ele apaga os tópicos.

## Problemas comuns

| Problema | Solução |
|---|---|
| Kafka UI não carrega os brokers | `docker compose down -v && docker compose up -d` em `kafka/` |
| Notebook dá `Py4JJavaError` ao ler o Kafka | Execute a DAG antes, para criar e popular o tópico |
| Tabelas não aparecem no PostgreSQL | `docker compose down -v && docker compose up -d` em `postgres/` |
| Mudança no `app.py` não aparece no dashboard | `docker compose restart` em `streamlit/` |
