"""Camada Bronze: cópia fiel e imutável dos arquivos da fonte, particionada por dia.

    data/bronze/imdb/<dataset>/dt=<snapshot_date>/<arquivo>.tsv.gz
    data/bronze/imdb/<dataset>/dt=<snapshot_date>/_manifest.json

Idempotência: se a partição do dia já existe e o checksum confere, o download
é pulado. Reexecutar o mesmo dia reaproveita exatamente os mesmos bytes, o que
torna Silver e Gold reprodutíveis.
"""
import hashlib
import json
import logging
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pendulum
import requests
from airflow.exceptions import AirflowFailException

from imdb.config import (BRONZE_DIR, BRONZE_RETENTION, DATASETS, IMDB_BASE_URL,
                         SNAPSHOT_REFERENCE_DATASET, TIMEZONE)

log = logging.getLogger(__name__)

MANIFEST = "_manifest.json"
CHUNK = 8 * 1024 * 1024


def partition_dir(dataset: str, snapshot_date: str) -> Path:
    return BRONZE_DIR / "imdb" / dataset / f"dt={snapshot_date}"


def bronze_file(dataset: str, snapshot_date: str) -> Path:
    return partition_dir(dataset, snapshot_date) / DATASETS[dataset]


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(CHUNK), b""):
            h.update(block)
    return h.hexdigest()


def _valid_existing(part: Path, target: Path) -> dict | None:
    manifest_path = part / MANIFEST
    if not (manifest_path.exists() and target.exists()):
        return None
    manifest = json.loads(manifest_path.read_text())
    if target.stat().st_size == manifest["size_bytes"] and _sha256(target) == manifest["sha256"]:
        return manifest
    log.warning("Partição %s corrompida (checksum diferente) — baixando de novo.", part)
    return None


def published_date(last_modified: str) -> str:
    """'Tue, 08 Dec 2026 12:53:24 GMT' -> '2026-12-08' (no fuso de São Paulo)."""
    return pendulum.from_format(last_modified, "ddd, DD MMM YYYY HH:mm:ss z")         .in_timezone(TIMEZONE).to_date_string()


def source_published_at(dataset: str) -> pendulum.DateTime:
    """Consulta (HEAD, sem baixar nada) quando o IMDb publicou o arquivo."""
    resp = requests.head(f"{IMDB_BASE_URL}/{DATASETS[dataset]}", timeout=30)
    resp.raise_for_status()
    last_modified = resp.headers["Last-Modified"]
    return pendulum.from_format(last_modified, "ddd, DD MMM YYYY HH:mm:ss z")


def ingest(dataset: str, snapshot_date: str) -> dict:
    """Baixa um arquivo do IMDb para a partição do dia (streaming, escrita atômica)."""
    part = partition_dir(dataset, snapshot_date)
    target = part / DATASETS[dataset]

    existing = _valid_existing(part, target)
    if existing:
        log.info("Bronze %s dt=%s já existe e está íntegra — download pulado.", dataset, snapshot_date)
        return {**existing, "skipped": True}

    part.mkdir(parents=True, exist_ok=True)
    tmp = target.with_suffix(target.suffix + ".part")
    url = f"{IMDB_BASE_URL}/{DATASETS[dataset]}"
    log.info("Baixando %s", url)

    h = hashlib.sha256()
    size = 0
    # Erros de rede/HTTP sobem como exceção -> o Airflow faz retry com backoff.
    with requests.get(url, stream=True, timeout=(15, 120)) as resp:
        resp.raise_for_status()
        expected = int(resp.headers.get("Content-Length", 0))
        with open(tmp, "wb") as f:
            for block in resp.iter_content(CHUNK):
                f.write(block)
                h.update(block)
                size += len(block)
        etag = resp.headers.get("ETag")
        last_modified = resp.headers.get("Last-Modified")

    if expected and size != expected:
        tmp.unlink(missing_ok=True)
        raise IOError(f"Download incompleto de {dataset}: {size} de {expected} bytes")

    # O IMDb não publica os 4 arquivos ao mesmo tempo (pode haver horas de diferença).
    # A data do snapshot é definida apenas pelo arquivo de referência (title.ratings):
    # só ele precisa ser exatamente do dia processado. Os demais são cadastros que mudam
    # pouco; usa-se a versão mais recente, e a data de cada um fica no manifesto.
    if (dataset == SNAPSHOT_REFERENCE_DATASET and last_modified
            and published_date(last_modified) != snapshot_date):
        tmp.unlink(missing_ok=True)
        raise AirflowFailException(
            f"{dataset}: a fonte agora é de {published_date(last_modified)}, mas esta execução "
            f"processa {snapshot_date} (o IMDb publicou no meio da execução). A próxima "
            "execução processará a nova data."
        )

    os.replace(tmp, target)  # atômico: nunca existe arquivo "pela metade" com o nome final
    manifest = {
        "dataset": dataset,
        "snapshot_date": snapshot_date,
        "path": str(target),
        "source_url": url,
        "size_bytes": size,
        "sha256": h.hexdigest(),
        "etag": etag,
        "last_modified": last_modified,
        "downloaded_at": datetime.now(timezone.utc).isoformat(),
    }
    (part / MANIFEST).write_text(json.dumps(manifest, indent=2))
    log.info("Bronze %s dt=%s gravada: %.1f MB (Last-Modified na fonte: %s)",
             dataset, snapshot_date, size / 1e6, last_modified)
    return {**manifest, "skipped": False}


def apply_retention(keep: int = BRONZE_RETENTION) -> list[str]:
    """Mantém só as `keep` partições mais recentes de cada dataset (~640 MB/dia)."""
    removed = []
    for dataset in DATASETS:
        base = BRONZE_DIR / "imdb" / dataset
        if not base.exists():
            continue
        parts = sorted(p for p in base.iterdir() if p.is_dir() and p.name.startswith("dt="))
        for old in parts[:-keep] if keep > 0 else []:
            shutil.rmtree(old)
            removed.append(str(old))
    for r in removed:
        log.info("Retenção: removida %s", r)
    return removed
