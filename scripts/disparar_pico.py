#!/usr/bin/env python3
"""Simula o pico da Black Friday: cria N runs simultâneas da DAG captura_fakestore.

  python3 scripts/disparar_pico.py --runs 5 --tempo 20

Cada run tem dag_run_id e logical_date distintos e conf {"tempo_processamento_s": T}.
Credenciais: AIRFLOW_API_USER/AIRFLOW_API_PASSWORD ou o admin do airflow-scheduler/.env.
"""

import argparse
import base64
import json
import os
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

ENV_NUCLEO = Path(__file__).resolve().parent.parent / "airflow-scheduler" / ".env"
API_URL = os.environ.get("AIRFLOW_API_URL", "http://127.0.0.1:8080/api/v1")
DAG_ID = "captura_fakestore"


def _credenciais() -> tuple[str, str]:
    usuario = os.environ.get("AIRFLOW_API_USER")
    senha = os.environ.get("AIRFLOW_API_PASSWORD")
    if usuario and senha:
        return usuario, senha
    valores = {}
    for linha in ENV_NUCLEO.read_text().splitlines():
        if "=" in linha and not linha.lstrip().startswith("#"):
            chave, valor = linha.split("=", 1)
            valores[chave.strip()] = valor.strip()
    return valores["_AIRFLOW_WWW_USER_USERNAME"], valores["_AIRFLOW_WWW_USER_PASSWORD"]


def _api(metodo: str, caminho: str, corpo: dict | None = None) -> dict:
    usuario, senha = _credenciais()
    token = base64.b64encode(f"{usuario}:{senha}".encode()).decode()
    req = urllib.request.Request(
        API_URL + caminho,
        data=json.dumps(corpo).encode() if corpo is not None else None,
        method=metodo,
        headers={"Content-Type": "application/json", "Authorization": f"Basic {token}"},
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.load(resp)


def criar_run(indice: int, base: datetime, tempo: int) -> dict:
    # Microssegundos distintos: repetir o pico não colide com runs anteriores nem
    # com as runs @hourly, que caem na hora cheia.
    logical_date = base + timedelta(microseconds=indice)
    corpo = {
        "dag_run_id": f"pico__{base:%Y%m%dT%H%M%S%f}__{indice + 1:02d}",
        "logical_date": logical_date.isoformat(),
        "conf": {"tempo_processamento_s": tempo},
    }
    return _api("POST", f"/dags/{DAG_ID}/dagRuns", corpo)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--tempo", type=int, default=20, help="tempo_processamento_s de cada captura")
    args = parser.parse_args()

    if _api("GET", f"/dags/{DAG_ID}")["is_paused"]:
        raise SystemExit(f"A DAG {DAG_ID} está pausada; despause antes do pico.")

    base = datetime.now(timezone.utc)
    with ThreadPoolExecutor(max_workers=args.runs) as pool:
        runs = list(pool.map(lambda i: criar_run(i, base, args.tempo), range(args.runs)))

    print(f"{len(runs)} runs criadas em {datetime.now(ZoneInfo('America/Sao_Paulo')):%H:%M:%S} (America/Sao_Paulo):")
    for run in runs:
        print(f"  {run['dag_run_id']}  logical_date={run['logical_date']}  state={run['state']}")


if __name__ == "__main__":
    main()
