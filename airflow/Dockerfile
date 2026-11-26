# Imagem do Airflow estendida com as bibliotecas e o Spark usados pelo pipeline

# ------------------------------------------------------------
# Estágio auxiliar: só fornece o Java (JRE 17 oficial da Eclipse Temurin).
# A imagem do Airflow 2.6.0 é baseada em Debian bullseye, cujo suporte já
# terminou: os pacotes Java foram retirados dos mirrors e o apt-get falha.
# Copiar o JRE pronto evita depender do apt.
# ------------------------------------------------------------
FROM eclipse-temurin:17-jre AS java

FROM apache/airflow:2.6.0-python3.9

# ------------------------------------------------------------
# Java para o Spark: o spark-submit roda dentro do Airflow,
# como no exemplo do professor (airflow/README.md)
# ------------------------------------------------------------
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# ------------------------------------------------------------
# Bibliotecas do pipeline (producer), respeitando os constraints
# oficiais do Airflow 2.6.0 / Python 3.9
# ------------------------------------------------------------
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==2.6.0" -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.6.0/constraints-3.9.txt"

# ------------------------------------------------------------
# PySpark 3.5.8: mesma versão do contêiner spark. Instalado fora dos
# constraints (que fixam pyspark 3.4.0); a única dependência, py4j 0.10.9.7,
# é a mesma versão fixada pelos constraints.
# ------------------------------------------------------------
ENV SPARK_VERSION=3.5.8
RUN pip install --no-cache-dir pyspark==${SPARK_VERSION} py4j==0.10.9.7

# ------------------------------------------------------------
# JARs do S3A (MinIO) e do conector Kafka: mesmas versões do spark/Dockerfile.
# Baixados com Python (sem depender de wget/curl na imagem).
# ------------------------------------------------------------
RUN python - <<'EOF'
import os, urllib.request
import pyspark

jars_dir = os.path.join(os.path.dirname(pyspark.__file__), "jars")
spark = os.environ["SPARK_VERSION"]
maven = "https://repo1.maven.org/maven2"
jars = [
    "org/apache/hadoop/hadoop-aws/3.3.2/hadoop-aws-3.3.2.jar",
    "com/amazonaws/aws-java-sdk-bundle/1.11.1026/aws-java-sdk-bundle-1.11.1026.jar",
    f"org/apache/spark/spark-sql-kafka-0-10_2.12/{spark}/spark-sql-kafka-0-10_2.12-{spark}.jar",
    f"org/apache/spark/spark-token-provider-kafka-0-10_2.12/{spark}/spark-token-provider-kafka-0-10_2.12-{spark}.jar",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar",
]
for path in jars:
    dest = os.path.join(jars_dir, os.path.basename(path))
    urllib.request.urlretrieve(f"{maven}/{path}", dest)
    print("ok", os.path.basename(path), os.path.getsize(dest), "bytes")
EOF
