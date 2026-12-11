"""
# IMDb Medallion — Bronze → Silver → Gold

Pipeline diário que transforma os datasets públicos do IMDb
(https://datasets.imdbws.com, atualizados todo dia) em métricas analíticas de filmes.

| Camada | Onde | O quê |
|---|---|---|
| **Bronze** | `data/bronze/imdb/<dataset>/dt=YYYY-MM-DD/` | arquivos `.tsv.gz` originais + manifesto (sha256, ETag) |
| **Silver** | Postgres `silver.*` | filmes limpos/tipados, gêneros, diretores, pessoas e **histórico diário de notas** |
| **Gold** | Postgres `gold.*` | top por gênero, década × gênero, filmes em alta, ranking de diretores |

**Agendamento:** todo dia às 21h (America/Sao_Paulo). O dia do snapshot é a data em que o IMDb
**publicou** os arquivos; se ainda não há dia novo, a execução é pulada (skipped).

**Reprocessar um dia já baixado:** *Trigger DAG w/ config* com `{"snapshot_date": "YYYY-MM-DD"}`.
**Refazer o dia atual:** *Trigger DAG w/ config* com `{"forcar_reprocessamento": true}`.
"""
from datetime import timedelta

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException, AirflowSkipException
from airflow.operators.python import get_current_context
from airflow.utils.task_group import TaskGroup

from imdb import bronze, callbacks, config, db, gold, quality, silver

default_args = {
    "owner": "dados-filmes",
    # Resiliência: retry com backoff exponencial (1min, 2min, 4min... até 20min)
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
    "on_retry_callback": callbacks.on_task_retry,
    "on_failure_callback": callbacks.on_task_failure,
    "execution_timeout": timedelta(minutes=45),
}


def _already_processed(snapshot_date: str) -> bool:
    """O dia conta como processado quando a Gold dele existe (só é gravada após o
    portão de qualidade). Olhar o próprio dado é mais confiável que um registro de log."""
    with db.dw_transaction() as cur:
        cur.execute(
            "SELECT 1 FROM gold.top_movies_by_genre WHERE snapshot_date = %s LIMIT 1",
            (snapshot_date,),
        )
        return cur.fetchone() is not None


def _reference_missing(snapshot_date: str) -> bool:
    # Apenas o arquivo de notas define o dia; os demais cadastros ausentes na partição
    # são obtidos na versão mais recente pela task de ingestão.
    return not bronze.bronze_file(config.SNAPSHOT_REFERENCE_DATASET, snapshot_date).exists()


@dag(
    dag_id="imdb_medallion",
    description="IMDb datasets -> Bronze (arquivos) -> Silver (Postgres) -> Gold (métricas)",
    # Todo dia às 21h: o IMDb publica pela manhã (horário variável), então no fim do dia
    # o arquivo novo já está disponível. Se mesmo assim não houver dia novo, a execução é pulada.
    schedule="0 21 * * *",
    # Início da operação: 08/12 às 21h. A 1ª execução agendada é a de 09/12 às 21h.
    start_date=pendulum.datetime(2026, 12, 8, 21, tz=config.TIMEZONE),
    catchup=False,           # o IMDb só publica o snapshot atual: backfill não teria dado
    max_active_runs=1,       # duas execuções simultâneas brigariam pelas mesmas partições
    default_args=default_args,
    on_success_callback=callbacks.on_dag_success,
    on_failure_callback=callbacks.on_dag_failure,
    sla_miss_callback=callbacks.on_sla_miss,
    params={"snapshot_date": None, "forcar_reprocessamento": False},
    doc_md=__doc__,
    tags=["imdb", "medallion", "bronze", "silver", "gold"],
)
def imdb_medallion():

    @task
    def preparar_schema() -> None:
        db.ensure_schema()

    @task
    def definir_snapshot() -> str:
        """Decide QUAL dia do IMDb esta execução processa.

        O dia do snapshot é a data em que o IMDb PUBLICOU os arquivos (header
        Last-Modified), e não a data em que o pipeline rodou. Assim:
          * IMDb publicou um dia novo      -> processa esse dia;
          * ainda não publicou nada novo   -> pula a execução inteira (skipped),
            sem criar um "dia falso" com os dados de ontem;
          * conf {"snapshot_date": "..."}  -> reprocessa um dia já guardado na Bronze;
          * params forcar_reprocessamento  -> reprocessa o dia atual mesmo já feito.
        """
        ctx = get_current_context()
        conf = ctx["dag_run"].conf or {}

        if conf.get("snapshot_date"):
            sd = pendulum.parse(conf["snapshot_date"]).to_date_string()
            if _reference_missing(sd):
                raise AirflowFailException(
                    f"As notas de {sd} não estão na Bronze e o IMDb só publica o dia atual."
                )
            print(f"Reprocessando o snapshot {sd} a partir da Bronze.")
            return sd

        published = bronze.source_published_at(config.SNAPSHOT_REFERENCE_DATASET)
        sd = published.in_timezone(config.TIMEZONE).to_date_string()
        print(f"IMDb publicou os arquivos em {published.in_timezone(config.TIMEZONE)} -> snapshot {sd}")

        if _already_processed(sd) and not conf.get("forcar_reprocessamento"):
            raise AirflowSkipException(
                f"Snapshot {sd} já foi processado e o IMDb ainda não publicou um dia novo. "
                "Nada a fazer — a próxima execução tenta de novo."
            )
        return sd

    schema = preparar_schema()
    snapshot = definir_snapshot()

    # ------------------------------------------------------------ BRONZE ---
    with TaskGroup("bronze", tooltip="Download dos arquivos brutos, particionados por dia") as tg_bronze:

        @task(retries=5, retry_delay=timedelta(seconds=30))
        def ingerir(dataset: str, snapshot_date: str) -> dict:
            manifest = bronze.ingest(dataset, snapshot_date)
            with db.dw_transaction() as cur:
                cur.execute("""
                    INSERT INTO meta.bronze_files (snapshot_date, dataset, path, size_bytes,
                                                   sha256, etag, last_modified, downloaded_at)
                    VALUES (%(snapshot_date)s, %(dataset)s, %(path)s, %(size_bytes)s,
                            %(sha256)s, %(etag)s, %(last_modified)s, %(downloaded_at)s)
                    ON CONFLICT (snapshot_date, dataset) DO UPDATE SET
                        path = EXCLUDED.path, size_bytes = EXCLUDED.size_bytes,
                        sha256 = EXCLUDED.sha256, etag = EXCLUDED.etag,
                        last_modified = EXCLUDED.last_modified,
                        downloaded_at = EXCLUDED.downloaded_at
                """, manifest)
            return {k: manifest[k] for k in ("dataset", "size_bytes", "sha256", "skipped")}

        @task
        def aplicar_retencao() -> list[str]:
            return bronze.apply_retention()

        # Dynamic task mapping: uma task por arquivo, em paralelo
        arquivos = ingerir.partial(snapshot_date=snapshot).expand(dataset=list(config.DATASETS))
        arquivos >> aplicar_retencao()

    # ------------------------------------------------------------ SILVER ---
    with TaskGroup("silver", tooltip="Limpeza, tipagem, deduplicação e upsert no Postgres") as tg_silver:

        @task(pool=config.DW_POOL, priority_weight=10)
        def filmes(snapshot_date: str) -> dict:
            return silver.load_movies(snapshot_date)

        @task(pool=config.DW_POOL)
        def notas(snapshot_date: str) -> dict:
            return silver.load_ratings(snapshot_date)

        @task(pool=config.DW_POOL)
        def diretores(snapshot_date: str) -> dict:
            return silver.load_directors(snapshot_date)

        @task(pool=config.DW_POOL)
        def pessoas(snapshot_date: str) -> dict:
            return silver.load_people(snapshot_date)

        t_filmes = filmes(snapshot)
        t_diretores = diretores(snapshot)
        t_filmes >> [notas(snapshot), t_diretores]
        t_diretores >> pessoas(snapshot)

    # ---------------------------------------------------------- QUALIDADE ---
    @task(retries=0)  # dado ruim não melhora com retry
    def portao_de_qualidade(snapshot_date: str) -> dict:
        return quality.run_checks(snapshot_date)

    # -------------------------------------------------------------- GOLD ---
    with TaskGroup("gold", tooltip="Métricas prontas para consumo analítico") as tg_gold:

        @task(pool=config.DW_POOL)
        def construir_modelo(model: str, snapshot_date: str) -> dict:
            return gold.build_model(model, snapshot_date)

        modelos = construir_modelo.partial(snapshot_date=snapshot).expand(model=config.GOLD_MODELS)

    # SLA no fim do pipeline (o Airflow não aceita SLA em tasks mapeadas)
    @task(sla=timedelta(hours=2))
    def publicar_resumo(snapshot_date: str) -> str:
        # Registra o snapshot desta run na auditoria (o callback completa estado e duração)
        ctx = get_current_context()
        with db.dw_transaction() as cur:
            cur.execute("""
                INSERT INTO meta.pipeline_runs (run_id, dag_id, snapshot_date, state, start_date)
                VALUES (%s, %s, %s, 'running', %s)
                ON CONFLICT (run_id) DO UPDATE SET snapshot_date = EXCLUDED.snapshot_date
            """, (ctx["run_id"], ctx["dag"].dag_id, snapshot_date, ctx["dag_run"].start_date))
        text = gold.summary(snapshot_date)
        print(text)
        return text

    qa = portao_de_qualidade(snapshot)
    schema >> snapshot >> tg_bronze >> tg_silver >> qa >> tg_gold >> publicar_resumo(snapshot)


imdb_medallion()
