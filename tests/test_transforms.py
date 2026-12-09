"""Testes das transformações puras da Silver (rodam sem Airflow e sem banco).

    docker compose run --rm airflow-scheduler python -m pytest -q /opt/airflow/tests
"""
import gzip
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))

from imdb import transforms  # noqa: E402

BASICS_TSV = (
    "tconst\ttitleType\tprimaryTitle\toriginalTitle\tisAdult\tstartYear\tendYear\truntimeMinutes\tgenres\n"
    "tt0000001\tshort\tCarmencita\tCarmencita\t0\t1894\t\\N\t1\tDocumentary,Short\n"
    "tt0111161\tmovie\tThe Shawshank Redemption\tThe Shawshank Redemption\t0\t1994\t\\N\t142\tDrama\n"
    'tt0000009\tmovie\tMiss "Jerry"\tMiss Jerry\t0\t1894\t\\N\t45\tRomance\n'
    "tt9999999\tmovie\tSem Ano\tSem Ano\t0\t\\N\t\\N\tReality-TV\t\\N\n"
    "tt0111161\tmovie\tThe Shawshank Redemption\tThe Shawshank Redemption\t0\t1994\t\\N\t142\tDrama\n"
)


def _write_gz(tmp_path, content: str) -> Path:
    path = tmp_path / "f.tsv.gz"
    with gzip.open(path, "wt", encoding="utf-8") as f:
        f.write(content)
    return path


def _read_all(path, cols):
    return pd.concat(transforms.read_imdb_tsv(path, cols, chunksize=2))


def test_read_tsv_trata_nulo_imdb_e_aspas(tmp_path):
    path = _write_gz(tmp_path, BASICS_TSV)
    df = _read_all(path, ["tconst", "primaryTitle", "startYear", "genres"])
    assert df.loc[df.tconst == "tt9999999", "startYear"].isna().all()
    assert df.loc[df.tconst == "tt9999999", "genres"].isna().all()
    # aspas dentro do título não podem quebrar o parsing (QUOTE_NONE)
    assert 'Miss "Jerry"' in df["primaryTitle"].tolist()


def test_clean_basics_filtra_filmes_tipa_e_deduplica(tmp_path):
    raw = _read_all(_write_gz(tmp_path, BASICS_TSV),
                    ["tconst", "titleType", "primaryTitle", "originalTitle",
                     "isAdult", "startYear", "runtimeMinutes", "genres"])
    out = transforms.clean_basics(raw)
    assert set(out.tconst) == {"tt0111161", "tt0000009", "tt9999999"}  # sem o "short"
    assert out.tconst.is_unique
    shawshank = out.set_index("tconst").loc["tt0111161"]
    assert shawshank.start_year == 1994 and shawshank.runtime_minutes == 142
    assert not shawshank.is_adult
    # runtime inválido ("Reality-TV" na coluna errada) vira nulo, não erro
    assert pd.isna(out.set_index("tconst").loc["tt9999999", "runtime_minutes"])


def test_clean_ratings_descarta_invalidos():
    df = pd.DataFrame({
        "tconst": ["tt1", "tt2", "tt3", "tt4", "tt1"],
        "averageRating": ["8.5", "11", "abc", "7.0", "8.6"],
        "numVotes": ["100", "10", "5", "0", "120"],
    })
    out = transforms.clean_ratings(df).set_index("tconst")
    assert list(out.index) == ["tt1"]               # tt2 >10, tt3 não numérico, tt4 0 votos
    assert out.loc["tt1", "num_votes"] == 120       # duplicata: fica a última


def test_explode_directors():
    df = pd.DataFrame({
        "tconst": ["tt1", "tt2", "tt3"],
        "directors": ["nm1,nm2", None, "nm3,lixo"],
    })
    out = transforms.explode_directors(df, movie_ids={"tt1", "tt3"})
    assert sorted(map(tuple, out.values.tolist())) == [("tt1", "nm1"), ("tt1", "nm2"), ("tt3", "nm3")]


def test_clean_people_so_quem_interessa():
    df = pd.DataFrame({
        "nconst": ["nm1", "nm2"],
        "primaryName": ["Akira Kurosawa", "Outra Pessoa"],
        "birthYear": ["1910", None],
        "deathYear": ["1998", None],
    })
    out = transforms.clean_people(df, wanted={"nm1"})
    assert out.to_dict("records") == [
        {"nconst": "nm1", "primary_name": "Akira Kurosawa", "birth_year": 1910, "death_year": 1998}
    ]


def test_data_do_snapshot_e_a_data_de_publicacao_em_sao_paulo():
    from imdb.bronze import published_date
    assert published_date("Tue, 08 Dec 2026 12:53:24 GMT") == "2026-12-08"
    # publicado 01:30 UTC = 22:30 do dia anterior em São Paulo
    assert published_date("Wed, 09 Dec 2026 01:30:00 GMT") == "2026-12-08"
