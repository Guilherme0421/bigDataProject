# Manual de instalação

Este guia monta o ambiente completo do zero. Depois da primeira instalação, o dia a dia se resume a `./start.sh` e `./stop.sh` (seção 4).

## 1. Requisitos

| Item | Observação |
|---|---|
| Linux com Docker Engine e Docker Compose v2 | Testado em Linux com cgroup v2 |
| 8 GB de RAM livres (recomendado) | Kafka, Spark e Airflow são os serviços mais pesados |
| Acesso à internet no primeiro build | As imagens baixam o Spark, os JARs e as bibliotecas Python |
| Portas livres | 5050, 5432, 8080, 8083, 8501, 8889, 9000, 9001, 9092, 9093 |

Se o seu usuário não estiver no grupo `docker`, use `sudo` antes dos comandos `docker`.

## 2. Estrutura dos serviços

Cada ferramenta tem a própria pasta com um `docker-compose.yml`. Todos os contêineres se comunicam pela rede externa `mybridge`.

| Pasta | Contêineres | Ordem de subida |
|---|---|---|
| `minio/` | `minio` | 1 |
| `kafka/` | `zookeeper`, `kafka1`, `kafka2`, `kafka-ui` | 2 |
| `spark/` | `spark` (Jupyter + PySpark) | 3 |
| `postgres/` | `postgres-dw`, `pgadmin` | 4 |
| `airflow/` | `postgres`, `airflow-webserver`, `airflow-scheduler`, `airflow-init` | 5 |
| `streamlit/` | `streamlit` | 6 |

## 3. Primeira instalação

Execute os comandos a partir da raiz do repositório.

### 3.1 Rede

```bash
docker network create mybridge
```

### 3.2 MinIO

```bash
cd minio && docker compose up -d && cd ..
```

No console (http://localhost:9001, usuário `minioadmin`, senha `minioadmin`):

1. Crie o bucket `air-quality`.
2. Dentro dele, crie o caminho `raw`.
3. Faça o upload de `pipeline/airquality.csv`. O arquivo deve ficar em `air-quality/raw/airquality.csv`.

### 3.3 Kafka

```bash
cd kafka && docker compose up -d && cd ..
```

Para conferir se os dois brokers estão respondendo:

```bash
docker exec kafka-kafka1-1 kafka-broker-api-versions --bootstrap-server kafka1:9092 | grep -E '^kafka'
```

A Kafka UI (http://localhost:8083) deve mostrar 2 brokers online.

### 3.4 Spark + Jupyter

```bash
cd spark && ./permissions.sh && docker compose up -d --build && cd ..
```

O primeiro build demora, porque baixa o Spark 3.5.8 e os JARs (S3A, Kafka e Delta). Para obter o link com o token do Jupyter:

```bash
docker compose -f spark/docker-compose.yml logs spark | grep -E 'lab\?token=' | tail -1
```

Abra o link trocando a porta `8888` por **8889**.

### 3.5 PostgreSQL + pgAdmin

```bash
cd postgres && docker compose up -d && cd ..
```

Na primeira subida, o PostgreSQL executa `postgres/init/01_schema.sql`, que cria as tabelas e as views. Para conferir:

```bash
docker exec postgres-dw psql -U admin -d airquality -c '\dt'
```

O resultado deve listar `readings`, `gold_hourly_profile`, `gold_daily_summary` e `gold_alerts`.

O script de inicialização só roda com o volume vazio. Para recriar o banco do zero, use `docker compose down -v` dentro de `postgres/` e suba de novo.

### 3.6 Airflow

Os scripts do material de base preparam as pastas, o banco e a chave Fernet. Rode-os apenas na primeira vez:

```bash
cd airflow
chmod +x *.sh
sudo ./pre-setup.sh
sudo ./post-setup.sh
sudo chown $USER:$USER docker-compose.yml fernet_key.txt
sudo chown -R $USER:$USER dags plugins
```

Em seguida, construa a imagem própria (`airflow-bigdata:2.6.0`) e suba os serviços:

```bash
docker compose up -d --build
cd ..
```

A interface fica em http://localhost:8080 (usuário `admin`, senha `admin`). Para confirmar que a DAG foi carregada sem erros:

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler airflow dags list-import-errors
```

O resultado esperado é `No data found`.

### 3.7 Streamlit

```bash
cd streamlit && docker compose up -d --build && cd ..
```

O dashboard fica em http://localhost:8501. Ele só mostra dados depois da primeira execução da DAG.

### 3.8 Conferir a integração

Todos os contêineres devem aparecer na rede `mybridge`:

```bash
docker network inspect mybridge --format '{{range .Containers}}{{.Name}} {{end}}'
```

Teste de conexão do Airflow com Kafka, MinIO e PostgreSQL:

```bash
docker compose -f airflow/docker-compose.yml exec airflow-scheduler python -c "import socket; [print(h, p, 'OK') or socket.create_connection((h, p), 3).close() for h, p in [('kafka1', 9092), ('kafka2', 9093), ('minio', 9000), ('postgres-dw', 5432)]]"
```

## 4. Uso diário: subir e parar tudo

Depois da primeira instalação, os scripts da raiz sobem e param todos os serviços na ordem correta.

```bash
./start.sh
```

```bash
./stop.sh
```

O `stop.sh` usa `docker compose stop`, que preserva os contêineres e os dados. Evite `docker compose down` no Kafka: ele remove os contêineres e os tópicos são perdidos.

Quando um `Dockerfile` ou `requirements.txt` for alterado, refaça o build apenas daquele serviço:

```bash
cd airflow && docker compose up -d --build
```

## 5. Problemas comuns

| Sintoma | Causa | Solução |
|---|---|---|
| Kafka UI carregando sem parar; `kafka1` em `Exited (1)` com `UnknownHostException: zookeeper` | O Zookeeper 7.2.2 (Java 11) falha em hosts com cgroup v2 | As imagens já estão na 7.7.1. Se o problema aparecer, rode `docker compose down -v && docker compose up -d` em `kafka/` |
| `ModuleNotFoundError: No module named 'kafka'` no Airflow | Os contêineres usam uma imagem antiga | `docker compose build && docker compose up -d --force-recreate` em `airflow/` |
| Permissão negada ao editar `airflow/dags` | A pasta foi criada com dono `50000` pelo `pre-setup.sh` | `sudo chown -R $USER:$USER dags plugins` |
| Jupyter não mostra o token nos logs | Uma senha foi definida e salva em `spark/config/` | `rm spark/config/jupyter_server_config.json` e `docker compose restart spark` |
| `Py4JJavaError` no notebook ao ler o Kafka | Tópico `sensor_raw` inexistente ou vazio | Execute a DAG (ela recria e popula o tópico) e rode o notebook de novo |
| Tabelas ausentes no PostgreSQL | O volume já existia quando o `init.sql` foi adicionado | `docker compose down -v && docker compose up -d` em `postgres/` |
| Alteração no `streamlit/app.py` não aparece | O arquivo montado no contêiner foi substituído no host | `docker compose restart` em `streamlit/` |
| Build do Airflow falha com erro de `apt` | O Debian bullseye da imagem base está sem suporte | Não use `apt` no `airflow/Dockerfile`; o Java já é copiado da imagem `eclipse-temurin` |
