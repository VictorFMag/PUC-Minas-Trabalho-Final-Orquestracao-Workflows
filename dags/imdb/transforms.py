"""Transformações puras (sem Airflow, sem banco) — fáceis de testar com pytest.

Os TSVs do IMDb usam:
  * TAB como separador e nenhuma aspa (QUOTE_NONE);
  * "\\N" para representar nulo;
  * listas dentro de um campo separadas por vírgula (genres, directors).
"""
import csv
from typing import Iterator, Iterable, Optional

import pandas as pd

IMDB_NULL = "\\N"


def read_imdb_tsv(path, usecols: Iterable[str], chunksize: int) -> Iterator[pd.DataFrame]:
    """Lê um .tsv.gz do IMDb em chunks, tudo como texto e com "\\N" -> NaN."""
    return pd.read_csv(
        path,
        sep="\t",
        usecols=list(usecols),
        dtype=str,
        na_values=[IMDB_NULL],
        keep_default_na=False,
        quoting=csv.QUOTE_NONE,
        compression="gzip",
        chunksize=chunksize,
        on_bad_lines="warn",
    )


def _to_int(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").astype("Int64")


def clean_basics(chunk: pd.DataFrame) -> pd.DataFrame:
    """title.basics -> apenas filmes, tipados e sem chaves duplicadas."""
    df = chunk[chunk["titleType"] == "movie"].copy()
    df = df.dropna(subset=["tconst", "primaryTitle"])
    out = pd.DataFrame(
        {
            "tconst": df["tconst"].str.strip(),
            "primary_title": df["primaryTitle"].str.strip(),
            "original_title": df["originalTitle"].str.strip(),
            "is_adult": df["isAdult"].fillna("0").eq("1"),
            "start_year": _to_int(df["startYear"]),
            "runtime_minutes": _to_int(df["runtimeMinutes"]),
            "genres": df["genres"],
        }
    )
    # Valores impossíveis viram nulo em vez de derrubar a carga
    out.loc[~out["start_year"].between(1870, 2100), "start_year"] = pd.NA
    out.loc[~out["runtime_minutes"].between(1, 6000), "runtime_minutes"] = pd.NA
    return out.drop_duplicates(subset="tconst", keep="last")


def clean_ratings(df: pd.DataFrame) -> pd.DataFrame:
    """title.ratings -> nota numérica (1..10) e votos inteiros positivos."""
    out = pd.DataFrame(
        {
            "tconst": df["tconst"].str.strip(),
            "average_rating": pd.to_numeric(df["averageRating"], errors="coerce"),
            "num_votes": _to_int(df["numVotes"]),
        }
    )
    valid = out["average_rating"].between(1, 10) & (out["num_votes"] > 0)
    return out[valid].dropna(subset=["tconst"]).drop_duplicates(subset="tconst", keep="last")


def explode_directors(chunk: pd.DataFrame, movie_ids: Optional[set] = None) -> pd.DataFrame:
    """title.crew -> uma linha por (filme, diretor)."""
    df = chunk.dropna(subset=["tconst", "directors"])
    if movie_ids is not None:
        df = df[df["tconst"].isin(movie_ids)]
    out = (
        df.assign(nconst=df["directors"].str.split(","))
        .explode("nconst")[["tconst", "nconst"]]
    )
    out["nconst"] = out["nconst"].str.strip()
    out = out[out["nconst"].str.match(r"^nm\d+$", na=False)]
    return out.drop_duplicates()


def clean_people(chunk: pd.DataFrame, wanted: Optional[set] = None) -> pd.DataFrame:
    """name.basics -> apenas as pessoas de interesse (ex.: diretores de filmes)."""
    df = chunk.dropna(subset=["nconst", "primaryName"])
    if wanted is not None:
        df = df[df["nconst"].isin(wanted)]
    out = pd.DataFrame(
        {
            "nconst": df["nconst"].str.strip(),
            "primary_name": df["primaryName"].str.strip(),
            "birth_year": _to_int(df["birthYear"]),
            "death_year": _to_int(df["deathYear"]),
        }
    )
    return out.drop_duplicates(subset="nconst", keep="last")
