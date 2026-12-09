"""Callbacks de ciclo de vida: registram tudo em log e em meta.* no DW.

Regra de ouro: callback NUNCA pode derrubar o pipeline. Por isso todo acesso
ao banco aqui é protegido por try/except.
"""
import logging

from imdb.db import dw_transaction

log = logging.getLogger("imdb.callbacks")


def _safe_exec(sql: str, params: tuple) -> None:
    try:
        with dw_transaction() as cur:
            cur.execute(sql, params)
    except Exception:  # noqa: BLE001 — observabilidade não pode quebrar o pipeline
        log.exception("Falha ao registrar evento de auditoria (ignorado).")


def _task_event(context, event: str) -> None:
    ti = context["task_instance"]
    error = context.get("exception")
    log.error(
        "[%s] dag=%s task=%s map_index=%s tentativa=%s erro=%r log=%s",
        event.upper(), ti.dag_id, ti.task_id, ti.map_index, ti.try_number, error, ti.log_url,
    )
    _safe_exec(
        """INSERT INTO meta.task_events (run_id, task_id, map_index, try_number, event, error)
           VALUES (%s, %s, %s, %s, %s, %s)""",
        (context["run_id"], ti.task_id, ti.map_index, ti.try_number, event,
         str(error)[:2000] if error else None),
    )


def on_task_retry(context) -> None:
    _task_event(context, "retry")


def on_task_failure(context) -> None:
    # Ponto de integração para alertas (Slack, e-mail, PagerDuty...).
    _task_event(context, "failed")


def _dag_run_event(context, state: str) -> None:
    dag_run = context["dag_run"]
    end = dag_run.end_date
    start = dag_run.start_date
    duration = (end - start).total_seconds() if (start and end) else None
    snapshot = None
    try:  # a data real do snapshot foi decidida pela task definir_snapshot
        ti = dag_run.get_task_instance("definir_snapshot")
        snapshot = ti.xcom_pull(task_ids="definir_snapshot") if ti else None
        if ti is not None and ti.state == "skipped":
            state = "sem_dado_novo"  # IMDb ainda não publicou um dia novo
    except Exception:  # noqa: BLE001
        log.warning("Não foi possível ler o snapshot da run %s", dag_run.run_id)
    log.info("DAG run %s terminou como %s em %ss", dag_run.run_id, state, duration)
    _safe_exec(
        """INSERT INTO meta.pipeline_runs
               (run_id, dag_id, snapshot_date, state, start_date, end_date, duration_s)
           VALUES (%s, %s, %s, %s, %s, %s, %s)
           ON CONFLICT (run_id) DO UPDATE SET
               snapshot_date = COALESCE(EXCLUDED.snapshot_date, meta.pipeline_runs.snapshot_date),
               state = EXCLUDED.state, end_date = EXCLUDED.end_date,
               duration_s = EXCLUDED.duration_s""",
        (dag_run.run_id, dag_run.dag_id, snapshot, state, start, end, duration),
    )


def on_dag_success(context) -> None:
    _dag_run_event(context, "success")


def on_dag_failure(context) -> None:
    _dag_run_event(context, "failed")


def on_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
    log.warning("SLA estourado na DAG %s: %s", dag.dag_id, task_list)
    for sla in slas:
        _safe_exec(
            """INSERT INTO meta.task_events (run_id, task_id, event, error)
               VALUES (%s, %s, 'sla_miss', %s)""",
            (str(sla.execution_date), sla.task_id, "Task não terminou dentro do SLA"),
        )
