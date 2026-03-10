# 🚀 Projeto Airflow — Docker + GitHub CI/CD + GCP

Pipeline de dados orquestrado com **Apache Airflow**, containerizado com **Docker Compose**, integrado ao **GitHub Actions** para CI/CD automático e utilizando **Google Cloud Storage (GCS)** como backend de dados.

---

## 🏗️ Arquitetura

```
GitHub Push ──► GitHub Actions CI (lint + testes)
    │
    └─ merge/tag ──► GitHub Actions CD ──► GHCR (imagem Docker)

Local:
  docker compose up ──► Airflow Stack ──► GCS Bucket
```

**Serviços Docker:**
| Serviço | Porta | Descrição |
|---|---|---|
| `airflow-webserver` | 8080 | Interface Web do Airflow |
| `airflow-scheduler` | — | Agendador de DAGs |
| `airflow-worker` | — | Executor Celery |
| `postgres` | 5432 | Banco de metadados |
| `redis` | 6379 | Broker Celery |
| `flower` *(opcional)* | 5555 | Monitor de tasks |

---

## ⚡ Quick Start

### 1. Pré-requisitos
- [Docker](https://docs.docker.com/get-docker/) e [Docker Compose](https://docs.docker.com/compose/install/) v2+
- [gcloud CLI](https://cloud.google.com/sdk/docs/install) *(para interagir com GCS)*
- Conta GCP com um bucket criado

### 2. Configurar variáveis de ambiente

```bash
cp .env.example .env
```

Edite o `.env` e preencha:
- `AIRFLOW__CORE__FERNET_KEY` — gere com:
  ```bash
  python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
  ```
- `AIRFLOW__WEBSERVER__SECRET_KEY` — gere com:
  ```bash
  python -c "import secrets; print(secrets.token_hex(32))"
  ```
- `GCS_BUCKET_NAME` — nome do seu bucket no GCS

### 3. Configurar credenciais GCP

```bash
mkdir -p credentials/
# Coloque o arquivo JSON da Service Account em:
# credentials/gcp-key.json
```

> **Nunca commite o arquivo `credentials/gcp-key.json`!** Ele está no `.gitignore`.

### 4. Criar pasta de logs

```bash
mkdir -p logs/
echo -e "AIRFLOW_UID=$(id -u)" >> .env
```

### 5. Subir a stack

```bash
docker compose up -d
```

### 6. Acessar a UI

Abra `http://localhost:8080` no navegador.

- **Usuário:** `admin`
- **Senha:** `admin` *(ou o valor definido em `.env`)*

---

## 📁 Estrutura do Projeto

```
projeto_Airflow/
├── .github/workflows/
│   ├── ci.yml          # CI: lint + testes
│   └── cd.yml          # CD: build + push Docker
├── dags/
│   └── example_gcs_dag.py
├── plugins/
├── tests/
│   └── test_dags.py
├── scripts/
│   └── entrypoint.sh
├── credentials/        # ← gitignored! Coloque o gcp-key.json aqui
├── logs/               # ← gitignored!
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── pyproject.toml
└── .env.example
```

---

## 🔄 CI/CD com GitHub Actions

### CI (Integração Contínua)
**Trigger:** `push` e `pull_request` para `main` e `develop`

```
lint (ruff) ──► testes (pytest com SQLite)
```

### CD (Entrega Contínua)
**Trigger:** criação de tag semântica (ex: `v1.0.0`)

```bash
git tag v1.0.0
git push origin v1.0.0
```

Isso publica automaticamente a imagem Docker em:
```
ghcr.io/<seu-usuario>/projeto_airflow:1.0.0
```

### GitHub Secrets necessários
| Secret | Descrição |
|---|---|
| `GITHUB_TOKEN` | Automático — usado para push no GHCR |
| `GCP_SA_KEY` | JSON da Service Account (base64) — para uso futuro em jobs GCP |

---

## ☁️ Integração GCP

### Criar Connection no Airflow

Via UI (`Admin > Connections`):
- **Conn Id:** `google_cloud_default`
- **Conn Type:** `Google Cloud`
- **Keyfile Path:** `/opt/airflow/credentials/gcp-key.json`

Ou via variável de ambiente no `.env`:
```
AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT=google-cloud-platform://?key_path=%2Fopt%2Fairflow%2Fcredentials%2Fgcp-key.json
```

### Setup do Bucket GCS (one-time)
```bash
# Criar bucket
gsutil mb -l US gs://seu-bucket-nome/

# Verificar permissões da Service Account
gcloud projects add-iam-policy-binding SEU_PROJETO \
  --member="serviceAccount:SEU_SA@SEU_PROJETO.iam.gserviceaccount.com" \
  --role="roles/storage.objectAdmin"
```

---

## 🧪 Desenvolvimento e Testes

### Rodando testes localmente

```bash
pip install apache-airflow==2.9.3 pytest ruff apache-airflow-providers-google

# Lint
ruff check dags/ tests/ plugins/

# Testes
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:////tmp/airflow/test.db"
airflow db migrate
pytest tests/ -v
```

### Comandos úteis Docker

```bash
# Ver logs do scheduler
docker compose logs -f airflow-scheduler

# Executar uma DAG manualmente
docker compose exec airflow-webserver airflow dags trigger example_gcs_pipeline

# Acessar o bash do container
docker compose exec airflow-webserver bash

# Subir flower (monitor Celery)
docker compose --profile flower up -d flower

# Parar tudo
docker compose down

# Parar e apagar volumes (reset completo)
docker compose down -v
```

---

## 📝 Adicionando uma Nova DAG

1. Crie um arquivo em `dags/minha_dag.py`
2. Defina `owner`, `tags` e `catchup=False`
3. Rode os testes: `pytest tests/ -v`
4. Faça commit e push — o CI valida automaticamente

---

## 🤝 Contribuindo

1. Crie uma branch: `git checkout -b feature/minha-feature`
2. Faça suas alterações e rode os testes
3. Abra um Pull Request para `develop`
4. Aguarde o CI passar antes do merge
