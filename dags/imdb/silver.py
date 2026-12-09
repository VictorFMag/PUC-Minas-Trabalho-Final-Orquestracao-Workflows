"""Camada Silver: limpeza, tipagem, deduplicação e carga idempotente no Postgres.

Estratégias de idempotência por tabela:
  * silver.movies          -> UPSERT por tconst (preserva first_seen; updated_at só
                              muda quando algum campo realmente mudou)
  * silver.movie_genres    -> substituição completa (derivada 100% do snapshot)
  * silver.movie_directors -> substituição completa (derivada 100% do snapshot)
  * silver.ratings_history -> DELETE + INSERT da partição snapshot_date
  * silver.people          -> UPSERT por nconst

Tudo roda numa única transação por task: falhou no meio, rollback total.
"""
import logging

from imdb import transforms
from imdb.bronze import bronze_file
from imdb.config import READ_CHUNKSIZE
from imdb.db import copy_df, dw_transaction

log = logging.getLogger(__name__)

MOVIE_COLS = ["tconst", "primary_title", "original_title", "is_adult",
              "start_year", "runtime_minutes", "genres"]


def load_movies(snapshot_date: str) -> dict:
    path = bronze_file("title.basics", snapshot_date)
    usecols = ["tconst", "titleType", "primaryTitle", "originalTitle",
               "isAdult", "startYear", "runtimeMinutes", "genres"]

    with dw_transaction() as cur:
        cur.execute("""
            CREATE TEMP TABLE stg_movies (
                tconst TEXT, primary_title TEXT, original_title TEXT, is_adult BOOLEAN,
                start_year INT, runtime_minutes INT, genres TEXT
            ) ON COMMIT DROP
        """)
        read = staged = 0
        for chunk in transforms.read_imdb_tsv(path, usecols, READ_CHUNKSIZE):
            read += len(chunk)
            staged += copy_df(cur, transforms.clean_basics(chunk), "stg_movies", MOVIE_COLS)
        log.info("title.basics: %s linhas lidas, %s filmes em staging", f"{read:,}", f"{staged:,}")
        if staged == 0:
            raise ValueError("Nenhum filme encontrado em title.basics — arquivo suspeito.")

        # Uma mesma chave pode aparecer em chunks diferentes: fica a última ocorrência
        cur.execute("CREATE INDEX ON stg_movies (tconst)")
        cur.execute("ANALYZE stg_movies")

        cur.execute("""
            SELECT
              count(*) FILTER (WHERE m.tconst IS NULL),
              count(*) FILTER (WHERE m.tconst IS NOT NULL AND
                 (m.primary_title, m.original_title, m.is_adult, m.start_year, m.runtime_minutes, m.genres)
                 IS DISTINCT FROM
                 (s.primary_title, s.original_title, s.is_adult, s.start_year, s.runtime_minutes, s.genres))
            FROM (SELECT DISTINCT ON (tconst) * FROM stg_movies ORDER BY tconst) s
            LEFT JOIN silver.movies m USING (tconst)
        """)
        new_rows, changed_rows = cur.fetchone()

        cur.execute("""
            INSERT INTO silver.movies AS m
                (tconst, primary_title, original_title, is_adult, start_year,
                 runtime_minutes, genres, first_seen, last_seen, updated_at)
            SELECT DISTINCT ON (tconst)
                   tconst, primary_title, original_title, is_adult, start_year,
                   runtime_minutes, genres, %(sd)s, %(sd)s, now()
            FROM stg_movies
            ORDER BY tconst
            ON CONFLICT (tconst) DO UPDATE SET
                primary_title   = EXCLUDED.primary_title,
                original_title  = EXCLUDED.original_title,
                is_adult        = EXCLUDED.is_adult,
                start_year      = EXCLUDED.start_year,
                runtime_minutes = EXCLUDED.runtime_minutes,
                genres          = EXCLUDED.genres,
                last_seen       = GREATEST(m.last_seen, EXCLUDED.last_seen),
                first_seen      = LEAST(m.first_seen, EXCLUDED.first_seen),
                updated_at      = CASE
                    WHEN (m.primary_title, m.original_title, m.is_adult, m.start_year,
                          m.runtime_minutes, m.genres)
                         IS DISTINCT FROM
                         (EXCLUDED.primary_title, EXCLUDED.original_title, EXCLUDED.is_adult,
                          EXCLUDED.start_year, EXCLUDED.runtime_minutes, EXCLUDED.genres)
                    THEN now() ELSE m.updated_at END
        """, {"sd": snapshot_date})

        # Gêneros: tabela derivada do snapshot -> substituição completa
        cur.execute("TRUNCATE silver.movie_genres")
        cur.execute("""
            INSERT INTO silver.movie_genres (tconst, genre)
            SELECT DISTINCT tconst, trim(g)
            FROM stg_movies, unnest(string_to_array(genres, ',')) AS g
            WHERE genres IS NOT NULL AND trim(g) <> ''
        """)
        genres_rows = cur.rowcount
        cur.execute("SELECT count(*) FROM silver.movies")
        total = cur.fetchone()[0]

    stats = {"lidas": read, "filmes": staged, "novos": new_rows,
             "alterados": changed_rows, "generos": genres_rows, "total_silver": total}
    log.info("silver.movies: %s", stats)
    return stats


def load_ratings(snapshot_date: str) -> dict:
    path = bronze_file("title.ratings", snapshot_date)
    with dw_transaction() as cur:
        cur.execute("""
            CREATE TEMP TABLE stg_ratings (
                tconst TEXT, average_rating NUMERIC(3,1), num_votes INT
            ) ON COMMIT DROP
        """)
        staged = 0
        for chunk in transforms.read_imdb_tsv(path, ["tconst", "averageRating", "numVotes"],
                                              READ_CHUNKSIZE):
            staged += copy_df(cur, transforms.clean_ratings(chunk), "stg_ratings",
                              ["tconst", "average_rating", "num_votes"])

        # Partição do dia é reescrita por inteiro -> reexecutar não duplica
        cur.execute("DELETE FROM silver.ratings_history WHERE snapshot_date = %s", (snapshot_date,))
        deleted = cur.rowcount
        cur.execute("""
            INSERT INTO silver.ratings_history (snapshot_date, tconst, average_rating, num_votes)
            SELECT DISTINCT ON (r.tconst) %s, r.tconst, r.average_rating, r.num_votes
            FROM stg_ratings r
            JOIN silver.movies m USING (tconst)
            ORDER BY r.tconst
        """, (snapshot_date,))
        inserted = cur.rowcount

    stats = {"ratings_lidos": staged, "filmes_com_nota": inserted, "substituidos": deleted}
    log.info("silver.ratings_history[%s]: %s", snapshot_date, stats)
    return stats


def load_directors(snapshot_date: str) -> dict:
    path = bronze_file("title.crew", snapshot_date)
    with dw_transaction() as cur:
        cur.execute("SELECT tconst FROM silver.movies")
        movie_ids = {row[0] for row in cur.fetchall()}

        cur.execute("CREATE TEMP TABLE stg_directors (tconst TEXT, nconst TEXT) ON COMMIT DROP")
        staged = 0
        for chunk in transforms.read_imdb_tsv(path, ["tconst", "directors"], READ_CHUNKSIZE):
            staged += copy_df(cur, transforms.explode_directors(chunk, movie_ids),
                              "stg_directors", ["tconst", "nconst"])

        cur.execute("TRUNCATE silver.movie_directors")
        cur.execute("""
            INSERT INTO silver.movie_directors (tconst, nconst)
            SELECT DISTINCT tconst, nconst FROM stg_directors
        """)
        inserted = cur.rowcount

    stats = {"pares_filme_diretor": inserted}
    log.info("silver.movie_directors: %s", stats)
    return stats


def load_people(snapshot_date: str) -> dict:
    """Só carrega pessoas que dirigiram algum filme (evita ~14 mi de linhas inúteis)."""
    path = bronze_file("name.basics", snapshot_date)
    cols = ["nconst", "primary_name", "birth_year", "death_year"]
    with dw_transaction() as cur:
        cur.execute("SELECT DISTINCT nconst FROM silver.movie_directors")
        wanted = {row[0] for row in cur.fetchall()}

        cur.execute("""
            CREATE TEMP TABLE stg_people (
                nconst TEXT, primary_name TEXT, birth_year INT, death_year INT
            ) ON COMMIT DROP
        """)
        staged = 0
        usecols = ["nconst", "primaryName", "birthYear", "deathYear"]
        for chunk in transforms.read_imdb_tsv(path, usecols, READ_CHUNKSIZE):
            staged += copy_df(cur, transforms.clean_people(chunk, wanted), "stg_people", cols)

        cur.execute("""
            INSERT INTO silver.people AS p (nconst, primary_name, birth_year, death_year, updated_at)
            SELECT DISTINCT ON (nconst) nconst, primary_name, birth_year, death_year, now()
            FROM stg_people ORDER BY nconst
            ON CONFLICT (nconst) DO UPDATE SET
                primary_name = EXCLUDED.primary_name,
                birth_year   = EXCLUDED.birth_year,
                death_year   = EXCLUDED.death_year,
                updated_at   = CASE
                    WHEN (p.primary_name, p.birth_year, p.death_year)
                         IS DISTINCT FROM
                         (EXCLUDED.primary_name, EXCLUDED.birth_year, EXCLUDED.death_year)
                    THEN now() ELSE p.updated_at END
        """)
        upserted = cur.rowcount

    stats = {"diretores_procurados": len(wanted), "encontrados": staged, "upsert": upserted}
    log.info("silver.people: %s", stats)
    return stats
