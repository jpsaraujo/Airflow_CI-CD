"""
test_dags.py
-------------
Testes de integridade e sanidade das DAGs do projeto.

Valida:
- Importação sem erros de sintaxe
- Ausência de ciclos no grafo de dependências
- Presença de atributos obrigatórios (owner, tags)
- Sem tasks duplicadas
"""

from __future__ import annotations

import importlib
import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

# Diretório das DAGs relativo a este arquivo de teste
DAGS_DIR = Path(__file__).resolve().parent.parent / "dags"


def get_dag_files() -> list[Path]:
    """Retorna todos os arquivos .py de DAGs (exceto __init__.py)."""
    return [f for f in DAGS_DIR.glob("*.py") if f.name != "__init__.py"]


# ---------------------------------------------------------------------------
# Testes de Importação
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("dag_file", get_dag_files(), ids=lambda f: f.name)
def test_dag_import_no_errors(dag_file: Path) -> None:
    """Garante que cada arquivo de DAG importa sem erros."""
    import sys

    # Mock do GCSHook para não precisar de credenciais reais
    with patch.dict("sys.modules", {"airflow.providers.google.cloud.hooks.gcs": MagicMock()}):
        spec = importlib.util.spec_from_file_location(dag_file.stem, dag_file)
        module = importlib.util.module_from_spec(spec)
        try:
            spec.loader.exec_module(module)
        except Exception as e:
            pytest.fail(f"Erro ao importar {dag_file.name}: {e}")


# ---------------------------------------------------------------------------
# Testes de Estrutura das DAGs
# ---------------------------------------------------------------------------
@pytest.fixture()
def loaded_dags():
    """Carrega todas as DAGs usando o DagBag do Airflow."""
    from airflow.models import DagBag

    with patch.dict(os.environ, {"GCS_BUCKET_NAME": "test-bucket"}):
        dagbag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    return dagbag


def test_no_import_errors_in_dagbag(loaded_dags) -> None:
    """DagBag não deve ter erros de importação."""
    assert loaded_dags.import_errors == {}, (
        f"Erros de importação nas DAGs:\n" + "\n".join(f"  {k}: {v}" for k, v in loaded_dags.import_errors.items())
    )


def test_dags_loaded(loaded_dags) -> None:
    """Pelo menos uma DAG deve estar carregada."""
    assert len(loaded_dags.dags) > 0, "Nenhuma DAG foi encontrada no DagBag!"


@pytest.mark.parametrize("dag_id,dag", [(k, v) for k, v in __import__("airflow.models", fromlist=["DagBag"]).DagBag(
    dag_folder=str(DAGS_DIR), include_examples=False
).dags.items()] if False else [])  # Parametrize lazy — ver abaixo
def test_placeholder():
    pass


class TestDagStructure:
    """Testes estruturais aplicados a cada DAG carregada."""

    @pytest.fixture(autouse=True)
    def setup(self, loaded_dags):
        self.dagbag = loaded_dags

    def test_no_cycles(self) -> None:
        """Nenhuma DAG deve ter ciclos no grafo de dependências."""
        for dag_id, dag in self.dagbag.dags.items():
            try:
                dag.test_cycle()
            except Exception as e:
                pytest.fail(f"Ciclo detectado na DAG '{dag_id}': {e}")

    def test_owner_defined(self) -> None:
        """Toda DAG deve ter owner definido nos default_args."""
        for dag_id, dag in self.dagbag.dags.items():
            owner = dag.default_args.get("owner") or dag.owner
            assert owner and owner != "airflow", (
                f"DAG '{dag_id}' usa owner padrão 'airflow'. Defina um owner específico."
            )

    def test_tags_defined(self) -> None:
        """Toda DAG deve ter pelo menos uma tag."""
        for dag_id, dag in self.dagbag.dags.items():
            assert dag.tags, f"DAG '{dag_id}' não tem tags definidas."

    def test_no_duplicate_task_ids(self) -> None:
        """Cada DAG não deve ter task IDs duplicados."""
        for dag_id, dag in self.dagbag.dags.items():
            task_ids = [task.task_id for task in dag.tasks]
            duplicates = [tid for tid in task_ids if task_ids.count(tid) > 1]
            assert not duplicates, f"DAG '{dag_id}' tem task IDs duplicados: {duplicates}"

    def test_catchup_is_false(self) -> None:
        """DAGs com schedule devem ter catchup=False por padrão."""
        for dag_id, dag in self.dagbag.dags.items():
            if dag.schedule_interval:
                assert not dag.catchup, (
                    f"DAG '{dag_id}' tem catchup=True. Use catchup=False para evitar execuções retroativas."
                )
