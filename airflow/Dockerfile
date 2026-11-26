# Imagem do Airflow estendida com as bibliotecas usadas pelas tarefas do pipeline
FROM apache/airflow:2.6.0-python3.9

COPY requirements.txt /requirements.txt

# Instala respeitando os constraints oficiais do Airflow 2.6.0 / Python 3.9,
# para não alterar as versões das dependências do próprio Airflow.
RUN pip install --no-cache-dir "apache-airflow==2.6.0" -r /requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.6.0/constraints-3.9.txt"
