#!/usr/bin/env python3
"""Controlador de escala dos workers Celery do Calango (1 a 5 réplicas).

Laço a cada 5 s:
  demanda = task instances queued + running na fila "default" (API REST do Airflow)
  meta    = min(5, max(1, ceil(demanda / WORKER_CONCURRENCY)))
  atual   = réplicas do serviço airflow-worker em execução ou iniciando (Docker)

  meta > atual            -> sobe na hora (docker compose up --no-recreate --scale)
  meta < atual por 30 s   -> remove UMA réplica ociosa com parada graciosa
  meta >= atual ou erro   -> zera a janela de descida

Uso:
  python3 autoscaler/controlador.py                    # laço de escala automática
  python3 autoscaler/controlador.py --remover <id>     # ensaio: remove uma réplica

Só biblioteca padrão. Roda no host, com o Docker CLI.
"""

import argparse
import base64
import json
import logging
import math
import os
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
COMPOSE_DINAMICO = RAIZ / "airflow-workers" / "docker-compose-workers-dynamic.yaml"
ENV_NUCLEO = RAIZ / "airflow-scheduler" / ".env"
ARQUIVO_LOG = Path(__file__).resolve().parent / "controlador.log"

PROJETO = "calango-workers"
SERVICO = "airflow-worker"
API_URL = os.environ.get("AIRFLOW_API_URL", "http://127.0.0.1:8080/api/v1")

MIN_WORKERS = 1
MAX_WORKERS = 5
WORKER_CONCURRENCY = 1
INTERVALO_S = 5
JANELA_DESCIDA_S = 30
TIMEOUT_PARADA_S = 180
PAGE_LIMIT = 100

log = logging.getLogger("controlador")


class ErroRemocao(Exception):
    """Falha ao parar ou remover uma réplica: o controlador encerra."""


# --------------------------------------------------------------------- Airflow


def _credenciais() -> tuple[str, str]:
    """Admin local: variáveis de ambiente ou o .env do núcleo."""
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


def _api_post(caminho: str, corpo: dict) -> dict:
    usuario, senha = _credenciais()
    token = base64.b64encode(f"{usuario}:{senha}".encode()).decode()
    req = urllib.request.Request(
        API_URL + caminho,
        data=json.dumps(corpo).encode(),
        method="POST",
        headers={"Content-Type": "application/json", "Authorization": f"Basic {token}"},
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        return json.load(resp)


def medir_demanda() -> dict:
    """Task instances queued + running na fila default, de todas as DAGs e runs."""
    resp = _api_post(
        "/dags/~/dagRuns/~/taskInstances/list",
        {"state": ["queued", "running"], "queue": ["default"], "page_limit": PAGE_LIMIT},
    )
    tis = resp["task_instances"]
    return {
        "total": resp["total_entries"],
        "queued": sum(1 for ti in tis if ti["state"] == "queued"),
        "running": sum(1 for ti in tis if ti["state"] == "running"),
        "completa": len(tis) >= resp["total_entries"],
        # hostname só existe depois que um worker pegou a task
        "hostnames_ativos": {ti["hostname"] for ti in tis if ti.get("hostname")},
        "hostnames_running": {ti["hostname"] for ti in tis if ti["state"] == "running" and ti.get("hostname")},
    }


def calcular_meta(demanda: int) -> int:
    return min(MAX_WORKERS, max(MIN_WORKERS, math.ceil(demanda / WORKER_CONCURRENCY)))


# ---------------------------------------------------------------------- Docker


def _docker(*args: str, timeout: int = 60) -> str:
    res = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout)
    if res.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args)}: {res.stderr.strip()}")
    return res.stdout.strip()


def listar_replicas() -> list[dict]:
    """Réplicas do serviço airflow-worker em execução ou iniciando."""
    ids = _docker(
        "ps", "-a", "-q",
        "--filter", f"label=com.docker.compose.project={PROJETO}",
        "--filter", f"label=com.docker.compose.service={SERVICO}",
    ).split()
    if not ids:
        return []
    dados = json.loads(_docker("inspect", *ids))
    replicas = []
    for c in dados:
        if c["State"]["Status"] not in ("created", "running", "restarting"):
            continue
        replicas.append({
            "id": c["Id"][:12],
            "nome": c["Name"].lstrip("/"),
            "hostname": c["Config"]["Hostname"],
            "numero": int(c["Config"]["Labels"].get("com.docker.compose.container-number", 0)),
        })
    return sorted(replicas, key=lambda r: r["numero"])


def escalar_para(n: int) -> None:
    subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE_DINAMICO), "up", "-d",
         "--no-recreate", "--scale", f"{SERVICO}={n}"],
        check=True, capture_output=True, text=True, timeout=300,
    )


def parar_e_remover(container: str) -> None:
    """docker stop --timeout 180 -> docker wait -> docker rm (só se saiu com 0)."""
    inicio = time.monotonic()
    log.info("parada solicitada: %s (docker stop --timeout %d)", container, TIMEOUT_PARADA_S)
    try:
        _docker("stop", "--timeout", str(TIMEOUT_PARADA_S), container, timeout=TIMEOUT_PARADA_S + 30)
        codigo = int(_docker("wait", container))
    except (RuntimeError, subprocess.TimeoutExpired, ValueError) as exc:
        raise ErroRemocao(f"falha ao parar {container}: {exc}") from exc
    duracao = time.monotonic() - inicio
    log.info("container %s saiu com código %d após %.1f s", container, codigo, duracao)
    if codigo != 0:
        raise ErroRemocao(f"{container} saiu com código {codigo}; preservado para diagnóstico")
    try:
        _docker("rm", container)
    except (RuntimeError, subprocess.TimeoutExpired) as exc:
        raise ErroRemocao(f"falha ao remover {container}: {exc}") from exc
    log.info("container %s removido", container)


# ------------------------------------------------------------------- Decisão


def escolher_replica_ociosa(replicas: list[dict], demanda: dict) -> dict | None:
    """Réplica que não executa nenhuma task, preservando pelo menos uma (§6.3)."""
    if len(replicas) <= MIN_WORKERS:
        return None
    ociosas = [r for r in replicas if r["hostname"] not in demanda["hostnames_running"]]
    # a de número mais alto, para manter a numeração do Compose compacta
    return ociosas[-1] if ociosas else None


def tentar_descer() -> tuple[str, bool]:
    """Reconsulta e remove uma réplica se for seguro. Retorna (ação para o log, removeu)."""
    demanda = medir_demanda()
    replicas = listar_replicas()
    meta, atual = calcular_meta(demanda["total"]), len(replicas)
    if meta >= atual:
        return f"descida adiada: meta {meta} >= atual {atual} na reconsulta", False
    if not demanda["completa"]:
        return "descida adiada: amostra de tasks incompleta", False
    conhecidos = {r["hostname"] for r in replicas}
    sem_replica = demanda["hostnames_ativos"] - conhecidos
    if sem_replica:
        log.warning("hostname(s) de task ativa sem réplica correspondente: %s", sorted(sem_replica))
        return "descida adiada: hostname sem réplica", False
    alvo = escolher_replica_ociosa(replicas, demanda)
    if alvo is None:
        return "descida adiada: nenhuma réplica ociosa", False
    parar_e_remover(alvo["id"])
    return f"desceu {atual} -> {atual - 1} (removido {alvo['nome']} / {alvo['id']})", True


def laco() -> None:
    log.info("controlador iniciado: %d..%d workers, ciclo %d s, janela de descida %d s",
             MIN_WORKERS, MAX_WORKERS, INTERVALO_S, JANELA_DESCIDA_S)
    excedente_desde = None
    while True:
        try:
            demanda = medir_demanda()
            replicas = listar_replicas()
            meta, atual = calcular_meta(demanda["total"]), len(replicas)
            acao, afetados = "manter", ""

            if meta > atual:
                antes = {r["id"] for r in replicas}
                escalar_para(meta)
                novos = [r for r in listar_replicas() if r["id"] not in antes]
                acao = f"subiu {atual} -> {meta}"
                afetados = ",".join(r["id"] for r in novos)
                excedente_desde = None
            elif meta < atual:
                agora = time.monotonic()
                if excedente_desde is None:
                    excedente_desde = agora
                espera = agora - excedente_desde
                if espera >= JANELA_DESCIDA_S:
                    acao, removeu = tentar_descer()  # bloqueia até a réplica sair (limitação aceita, §6.2)
                    if removeu:
                        excedente_desde = None  # reinicia a janela só após a saída (§6.2)
                else:
                    acao = f"excedente há {espera:.0f}/{JANELA_DESCIDA_S} s"
            else:
                excedente_desde = None
        except ErroRemocao:
            raise
        except Exception as exc:  # API ou Docker indisponível: registra e segue
            log.error("erro de consulta/escala: %s | janela de descida zerada", exc)
            excedente_desde = None
            time.sleep(INTERVALO_S)
            continue

        log.info("queued=%d running=%d total=%d meta=%d atual=%d | %s%s",
                 demanda["queued"], demanda["running"], demanda["total"], meta, atual,
                 acao, f" | containers: {afetados}" if afetados else "")
        time.sleep(INTERVALO_S)


def remover_manual(container: str) -> None:
    """Modo de ensaio (§5.5): mesmo procedimento de parada, sobre um container escolhido."""
    dados = json.loads(_docker("inspect", container))[0]
    labels = dados["Config"]["Labels"]
    if labels.get("com.docker.compose.project") != PROJETO or labels.get("com.docker.compose.service") != SERVICO:
        sys.exit(f"{container} não é uma réplica de {PROJETO}/{SERVICO}")
    if len(listar_replicas()) <= MIN_WORKERS:
        sys.exit("é preciso restar outro worker; remoção recusada")
    log.info("ensaio de remoção: %s (hostname %s)", dados["Name"].lstrip("/"), dados["Config"]["Hostname"])
    parar_e_remover(container)


def main() -> None:
    os.environ["TZ"] = "America/Sao_Paulo"  # horários do log no fuso da DAG e da UI
    time.tzset()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[logging.StreamHandler(), logging.FileHandler(ARQUIVO_LOG)],
    )
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--remover", metavar="CONTAINER", help="remove uma réplica com parada graciosa (ensaio)")
    args = parser.parse_args()
    try:
        if args.remover:
            remover_manual(args.remover)
        else:
            laco()
    except ErroRemocao as exc:
        log.error("%s | controlador encerrado; inspecionar o container antes de relançar", exc)
        sys.exit(1)
    except KeyboardInterrupt:
        log.info("controlador interrompido pelo operador")


if __name__ == "__main__":
    main()
