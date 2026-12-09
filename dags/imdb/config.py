"""Configuração central do pipeline IMDb Medallion.

Tudo que pode mudar entre ambientes vem de variáveis de ambiente
(definidas no docker-compose.yml); o restante são constantes de negócio.
"""
import os
from pathlib import Path

# --- Fonte -------------------------------------------------------------------
IMDB_BASE_URL = "https://datasets.imdbws.com"

# Arquivos ingeridos na Bronze (nome lógico -> arquivo na fonte)
DATASETS = {
    "title.basics": "title.basics.tsv.gz",    # cadastro de títulos
    "title.ratings": "title.ratings.tsv.gz",  # nota média e nº de votos (muda todo dia)
    "title.crew": "title.crew.tsv.gz",        # diretores e roteiristas por título
    "name.basics": "name.basics.tsv.gz",      # cadastro de pessoas
}

# O "dia" de um snapshot é a data em que o IMDb publicou este arquivo (Last-Modified).
# title.ratings é o arquivo que muda todo dia — é ele que define se há dia novo.
SNAPSHOT_REFERENCE_DATASET = "title.ratings"

# --- Armazenamento -----------------------------------------------------------
BRONZE_DIR = Path(os.getenv("IMDB_BRONZE_DIR", "/opt/airflow/data/bronze"))
BRONZE_RETENTION = int(os.getenv("IMDB_BRONZE_RETENTION", "7"))  # dias mantidos (~640 MB cada)
DW_CONN_ID = "imdb_dw"

# --- Orquestração ------------------------------------------------------------
TIMEZONE = "America/Sao_Paulo"
DW_POOL = "dw_pool"           # limita cargas pesadas simultâneas no Postgres
READ_CHUNKSIZE = 500_000      # linhas por chunk ao ler os TSVs (controla memória)

# --- Regras de negócio (Gold) ------------------------------------------------
# Nota ponderada (fórmula bayesiana usada no IMDb Top 250):
#   WR = v/(v+m) * R + m/(v+m) * C
WEIGHTED_RATING_M = 25_000    # "peso" da média global (m)
GOLD_MIN_VOTES = 5_000        # mínimo de votos para entrar nos rankings
TOP_N_PER_GENRE = 20
TRENDING_TOP_N = 50
DIRECTOR_MIN_MOVIES = 5
DIRECTOR_MIN_VOTES_PER_MOVIE = 10_000

# Modelos Gold: cada um é um arquivo sql/gold/<nome>.sql (rodam em paralelo)
GOLD_MODELS = [
    "top_movies_by_genre",
    "genre_decade_stats",
    "trending_movies",
    "director_ranking",
]

SQL_DIR = Path(__file__).parent / "sql"
