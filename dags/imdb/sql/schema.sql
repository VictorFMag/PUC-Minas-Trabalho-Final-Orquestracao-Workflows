-- =============================================================================
-- Schema do Data Warehouse IMDb (idempotente: pode rodar a cada execução)
--   bronze -> arquivos brutos no disco (data/bronze), auditados em meta.bronze_files
--   silver -> dados limpos, tipados e deduplicados
--   gold   -> métricas prontas para consumo, versionadas por snapshot_date
--   meta   -> auditoria e observabilidade do pipeline
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS meta;

-- ----------------------------------------------------------------- SILVER ---
CREATE TABLE IF NOT EXISTS silver.movies (
    tconst           TEXT PRIMARY KEY,
    primary_title    TEXT NOT NULL,
    original_title   TEXT,
    is_adult         BOOLEAN NOT NULL DEFAULT FALSE,
    start_year       INT,
    runtime_minutes  INT,
    genres           TEXT,
    first_seen       DATE NOT NULL,   -- primeiro snapshot em que o filme apareceu
    last_seen        DATE NOT NULL,   -- último snapshot em que o filme apareceu
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now()  -- última mudança real
);

CREATE TABLE IF NOT EXISTS silver.movie_genres (
    tconst  TEXT NOT NULL,
    genre   TEXT NOT NULL,
    PRIMARY KEY (tconst, genre)
);
CREATE INDEX IF NOT EXISTS ix_movie_genres_genre ON silver.movie_genres (genre);

-- Histórico diário de notas: base para tendências (o IMDb só publica o "agora")
CREATE TABLE IF NOT EXISTS silver.ratings_history (
    snapshot_date   DATE NOT NULL,
    tconst          TEXT NOT NULL,
    average_rating  NUMERIC(3,1) NOT NULL,
    num_votes       INT NOT NULL,
    PRIMARY KEY (snapshot_date, tconst)
);

CREATE TABLE IF NOT EXISTS silver.movie_directors (
    tconst  TEXT NOT NULL,
    nconst  TEXT NOT NULL,
    PRIMARY KEY (tconst, nconst)
);
CREATE INDEX IF NOT EXISTS ix_movie_directors_nconst ON silver.movie_directors (nconst);

CREATE TABLE IF NOT EXISTS silver.people (
    nconst        TEXT PRIMARY KEY,
    primary_name  TEXT NOT NULL,
    birth_year    INT,
    death_year    INT,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ------------------------------------------------------------------- GOLD ---
CREATE TABLE IF NOT EXISTS gold.top_movies_by_genre (
    snapshot_date    DATE NOT NULL,
    genre            TEXT NOT NULL,
    rank             INT  NOT NULL,
    tconst           TEXT NOT NULL,
    title            TEXT NOT NULL,
    start_year       INT,
    average_rating   NUMERIC(3,1) NOT NULL,
    num_votes        INT NOT NULL,
    weighted_rating  NUMERIC(5,3) NOT NULL,
    PRIMARY KEY (snapshot_date, genre, rank)
);

CREATE TABLE IF NOT EXISTS gold.genre_decade_stats (
    snapshot_date       DATE NOT NULL,
    decade              INT  NOT NULL,
    genre               TEXT NOT NULL,
    n_movies            INT  NOT NULL,
    n_rated_movies      INT  NOT NULL,
    avg_rating          NUMERIC(4,2),
    total_votes         BIGINT NOT NULL,
    median_runtime_min  NUMERIC(6,1),
    PRIMARY KEY (snapshot_date, decade, genre)
);

CREATE TABLE IF NOT EXISTS gold.trending_movies (
    snapshot_date      DATE NOT NULL,
    rank               INT  NOT NULL,
    tconst             TEXT NOT NULL,
    title              TEXT NOT NULL,
    start_year         INT,
    previous_snapshot  DATE NOT NULL,
    votes_before       INT NOT NULL,
    votes_now          INT NOT NULL,
    votes_delta        INT NOT NULL,
    votes_growth_pct   NUMERIC(10,2) NOT NULL,
    rating_before      NUMERIC(3,1) NOT NULL,
    rating_now         NUMERIC(3,1) NOT NULL,
    PRIMARY KEY (snapshot_date, rank)
);

CREATE TABLE IF NOT EXISTS gold.director_ranking (
    snapshot_date  DATE NOT NULL,
    rank           INT  NOT NULL,
    nconst         TEXT NOT NULL,
    director       TEXT NOT NULL,
    n_movies       INT  NOT NULL,
    avg_rating     NUMERIC(4,2) NOT NULL,
    total_votes    BIGINT NOT NULL,
    best_title     TEXT NOT NULL,
    best_rating    NUMERIC(3,1) NOT NULL,
    PRIMARY KEY (snapshot_date, rank)
);

-- Views "latest": sempre o snapshot mais recente (o que um BI consumiria)
CREATE OR REPLACE VIEW gold.v_top_movies_by_genre AS
    SELECT * FROM gold.top_movies_by_genre
    WHERE snapshot_date = (SELECT max(snapshot_date) FROM gold.top_movies_by_genre);
CREATE OR REPLACE VIEW gold.v_genre_decade_stats AS
    SELECT * FROM gold.genre_decade_stats
    WHERE snapshot_date = (SELECT max(snapshot_date) FROM gold.genre_decade_stats);
CREATE OR REPLACE VIEW gold.v_trending_movies AS
    SELECT * FROM gold.trending_movies
    WHERE snapshot_date = (SELECT max(snapshot_date) FROM gold.trending_movies);
CREATE OR REPLACE VIEW gold.v_director_ranking AS
    SELECT * FROM gold.director_ranking
    WHERE snapshot_date = (SELECT max(snapshot_date) FROM gold.director_ranking);

-- ------------------------------------------------------------------- META ---
CREATE TABLE IF NOT EXISTS meta.bronze_files (
    snapshot_date  DATE NOT NULL,
    dataset        TEXT NOT NULL,
    path           TEXT NOT NULL,
    size_bytes     BIGINT NOT NULL,
    sha256         TEXT NOT NULL,
    etag           TEXT,
    last_modified  TEXT,
    downloaded_at  TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (snapshot_date, dataset)
);

CREATE TABLE IF NOT EXISTS meta.quality_checks (
    snapshot_date  DATE NOT NULL,
    check_name     TEXT NOT NULL,
    severity       TEXT NOT NULL,      -- error (bloqueia a Gold) | warn (só registra)
    observed       NUMERIC NOT NULL,
    rule           TEXT NOT NULL,
    passed         BOOLEAN NOT NULL,
    checked_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (snapshot_date, check_name)
);

CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id         TEXT PRIMARY KEY,
    dag_id         TEXT NOT NULL,
    snapshot_date  DATE,
    state          TEXT NOT NULL,
    start_date     TIMESTAMPTZ,
    end_date       TIMESTAMPTZ,
    duration_s     NUMERIC
);

CREATE TABLE IF NOT EXISTS meta.task_events (
    id          BIGSERIAL PRIMARY KEY,
    run_id      TEXT NOT NULL,
    task_id     TEXT NOT NULL,
    map_index   INT,
    try_number  INT,
    event       TEXT NOT NULL,         -- retry | failed | sla_miss
    error       TEXT,
    logged_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
