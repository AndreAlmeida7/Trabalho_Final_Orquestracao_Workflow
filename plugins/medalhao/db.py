"""Acesso ao DW (Postgres). SQL só com placeholders ``%s``: funciona com psycopg2 e psycopg3."""

from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path

SQL_DIR = Path(__file__).parent / "sql"


@contextmanager
def transacao(conn_id: str):
    """Cursor numa transação: commit no sucesso, rollback em qualquer erro."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    conn = PostgresHook(postgres_conn_id=conn_id).get_conn()
    try:
        with conn.cursor() as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def lock(cur, nome: str) -> None:
    """Serializa trechos críticos entre runs concorrentes (lock liberado no fim da transação)."""
    cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (nome,))


def sql(nome: str) -> str:
    return (SQL_DIR / nome).read_text(encoding="utf-8")


def aplicar_ddl(conn_id: str, arquivo: str) -> None:
    with transacao(conn_id) as cur:
        lock(cur, f"ddl:{arquivo}")
        cur.execute(sql(arquivo))


def registrar_auditoria(conn_id: str, camada: str, dag_id: str, run_id: str, resumo: dict) -> None:
    """Uma linha por (camada, run): reexecutar a run atualiza a linha em vez de duplicar."""
    import json

    with transacao(conn_id) as cur:
        cur.execute(
            """
            INSERT INTO ops.auditoria_execucao (camada, dag_id, run_id, resumo)
            VALUES (%s, %s, %s, %s::jsonb)
            ON CONFLICT (camada, run_id) DO UPDATE SET
                resumo = EXCLUDED.resumo, execucoes = ops.auditoria_execucao.execucoes + 1,
                registrado_em = now()
            """,
            (camada, dag_id, run_id, json.dumps(resumo, default=str, ensure_ascii=False)),
        )
