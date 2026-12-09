"""Camada Gold: cada modelo é um arquivo SQL em sql/gold/.

Todos os modelos seguem o mesmo contrato de idempotência:
    DELETE FROM gold.<tabela> WHERE snapshot_date = :sd;  INSERT ... ;
dentro de uma única transação. Reexecutar o mesmo dia substitui, nunca duplica,
e quem lê a tabela durante a carga vê a versão anterior completa (MVCC).
"""
import logging

from imdb import config
from imdb.db import dw_transaction, run_sql_file

log = logging.getLogger(__name__)


def model_params(snapshot_date: str) -> dict:
    return {
        "sd": snapshot_date,
        "m": config.WEIGHTED_RATING_M,
        "min_votes": config.GOLD_MIN_VOTES,
        "top_n": config.TOP_N_PER_GENRE,
        "trending_n": config.TRENDING_TOP_N,
        "dir_min_movies": config.DIRECTOR_MIN_MOVIES,
        "dir_min_votes": config.DIRECTOR_MIN_VOTES_PER_MOVIE,
    }


def build_model(model: str, snapshot_date: str) -> dict:
    if model not in config.GOLD_MODELS:
        raise ValueError(f"Modelo Gold desconhecido: {model}")
    with dw_transaction() as cur:
        run_sql_file(cur, f"gold/{model}.sql", model_params(snapshot_date))
        cur.execute(f"SELECT count(*) FROM gold.{model} WHERE snapshot_date = %s", (snapshot_date,))
        rows = cur.fetchone()[0]
    log.info("gold.%s[%s]: %s linhas", model, snapshot_date, rows)
    return {"model": model, "rows": rows}


def summary(snapshot_date: str) -> str:
    """Resumo em Markdown para o log final (e para o pitch :) )."""
    with dw_transaction() as cur:
        lines = [f"## Snapshot {snapshot_date}", "", "| Tabela Gold | Linhas |", "|---|---|"]
        for model in config.GOLD_MODELS:
            cur.execute(f"SELECT count(*) FROM gold.{model} WHERE snapshot_date = %s", (snapshot_date,))
            lines.append(f"| gold.{model} | {cur.fetchone()[0]:,} |")

        cur.execute("""
            SELECT rank, title, start_year, average_rating, num_votes
            FROM gold.top_movies_by_genre
            WHERE snapshot_date = %s AND genre = 'Drama' AND rank <= 5 ORDER BY rank
        """, (snapshot_date,))
        lines += ["", "**Top 5 Drama (nota ponderada)**", ""]
        lines += [f"{r[0]}. {r[1]} ({r[2]}) — {r[3]} ★, {r[4]:,} votos" for r in cur.fetchall()]

        cur.execute("""
            SELECT rank, title, votes_delta, votes_growth_pct, previous_snapshot
            FROM gold.trending_movies WHERE snapshot_date = %s AND rank <= 5 ORDER BY rank
        """, (snapshot_date,))
        trending = cur.fetchall()
        lines += ["", "**Em alta (votos ganhos desde o snapshot anterior)**", ""]
        if trending:
            lines += [f"{r[0]}. {r[1]} — +{r[2]:,} votos (+{r[3]}%) desde {r[4]}" for r in trending]
        else:
            lines.append("_Precisa de pelo menos 2 snapshots diários para calcular tendência._")
    return "\n".join(lines)
