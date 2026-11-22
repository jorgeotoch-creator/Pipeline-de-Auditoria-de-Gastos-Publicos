FROM apache/airflow:2.10.5

COPY requirements.txt /tmp/requirements.txt
# O constraints file do Airflow garante que o great-expectations não quebre as dependências dele.
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.12.txt"
