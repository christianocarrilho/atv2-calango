"""Captura de users, products e carts da FakeStore API (Calango Investimentos).

As três capturas rodam em paralelo, cada uma em um worker Celery, e gravam no
banco `calango`. A `consolidar` recebe os três retornos via XCom e registra qual
worker executou cada captura.
"""

import json
import logging
import socket
import time
from datetime import timedelta

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)


def _capturar(recurso: str) -> dict:
    contexto = get_current_context()
    tempo_processamento_s = int(contexto["params"]["tempo_processamento_s"])
    run_id = contexto["run_id"]
    worker = socket.gethostname()

    resposta = requests.get(f"https://fakestoreapi.com/{recurso}", timeout=30)
    resposta.raise_for_status()
    registros = resposta.json()

    # INSERT ... ON CONFLICT (id) DO UPDATE: runs concorrentes não duplicam linhas.
    coletado_em = pendulum.now("America/Sao_Paulo")
    PostgresHook(postgres_conn_id="calango_postgres").insert_rows(
        table=recurso,
        rows=[(r["id"], json.dumps(r), run_id, coletado_em) for r in registros],
        target_fields=["id", "dados", "run_id", "coletado_em"],
        replace=True,
        replace_index="id",
    )

    log.info("%s: %d registros gravados pelo worker %s", recurso, len(registros), worker)
    if tempo_processamento_s > 0:
        log.info("Simulando processamento por %d s", tempo_processamento_s)
        time.sleep(tempo_processamento_s)

    return {"recurso": recurso, "registros": len(registros), "worker": worker}


@dag(
    dag_id="captura_fakestore",
    start_date=pendulum.datetime(2026, 11, 1, tz="America/Sao_Paulo"),
    schedule="@hourly",
    catchup=False,
    max_active_runs=5,
    max_active_tasks=20,
    params={"tempo_processamento_s": Param(0, type="integer", minimum=0)},
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=2)},
    tags=["calango", "fakestore"],
)
def captura_fakestore():
    @task
    def capturar_users() -> dict:
        return _capturar("users")

    @task
    def capturar_products() -> dict:
        return _capturar("products")

    @task
    def capturar_carts() -> dict:
        return _capturar("carts")

    @task
    def consolidar(users: dict, products: dict, carts: dict) -> dict:
        distribuicao = {r["recurso"]: r["worker"] for r in (users, products, carts)}
        total = sum(r["registros"] for r in (users, products, carts))
        for recurso, worker in distribuicao.items():
            log.info("captura %-8s executada no worker %s", recurso, worker)
        log.info("total de registros capturados: %d", total)
        return {"total_registros": total, "distribuicao": distribuicao}

    consolidar(capturar_users(), capturar_products(), capturar_carts())


captura_fakestore()
