FROM apache/airflow:2.9.3-python3.11

# Mudar para root para instalação de dependências do sistema
USER root

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

# Volta para o usuário airflow para instalação de pacotes Python
USER airflow

# Copiar e instalar dependências Python extras
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Copiar código do projeto
COPY dags/ ${AIRFLOW_HOME}/dags/
COPY plugins/ ${AIRFLOW_HOME}/plugins/

# Script de entrypoint personalizado
COPY scripts/entrypoint.sh /entrypoint.sh
