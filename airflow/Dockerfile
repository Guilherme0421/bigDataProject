FROM eclipse-temurin:17-jre AS java

FROM apache/airflow:2.6.0-python3.9

# JRE copiado da imagem Temurin: o bullseye da imagem do Airflow está sem suporte e o apt não instala o Java
COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir "apache-airflow==2.6.0" -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.6.0/constraints-3.9.txt"

# Fora dos constraints, que fixam pyspark 3.4.0; mantém a mesma versão do contêiner spark
ENV SPARK_VERSION=3.5.8
RUN pip install --no-cache-dir pyspark==${SPARK_VERSION} py4j==0.10.9.7 delta-spark==3.2.1

# JARs S3A (MinIO), Kafka e Delta com as mesmas versões do spark/Dockerfile, mais o driver JDBC do PostgreSQL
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
    "io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar",
    "io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar",
    "org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar",
]
for path in jars:
    dest = os.path.join(jars_dir, os.path.basename(path))
    urllib.request.urlretrieve(f"{maven}/{path}", dest)
    print("ok", os.path.basename(path), os.path.getsize(dest), "bytes")
EOF
