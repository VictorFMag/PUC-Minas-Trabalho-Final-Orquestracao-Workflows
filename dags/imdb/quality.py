"""Portão de qualidade entre Silver e Gold.

Cada check é um SQL que devolve um número e uma regra sobre esse número.
  * severity="error" -> reprovado bloqueia a Gold (a task falha SEM retry, porque
                        tentar de novo não conserta dado ruim)
  * severity="warn"  -> só registra em meta.quality_checks e no log
"""
import logging
import operator
from dataclasses import dataclass

from airflow.exceptions import AirflowFailException

from imdb.db import dw_transaction

log = logging.getLogger(__name__)

OPS = {">=": operator.ge, "<=": operator.le, "==": operator.eq}


@dataclass(frozen=True)
class Check:
    name: str
    severity: str
    sql: str
    op: str
    threshold: float

    @property
    def rule(self) -> str:
        return f"{self.op} {self.threshold:g}"


CHECKS = [
    Check("filmes_volume_minimo", "error",
          "SELECT count(*) FROM silver.movies", ">=", 100_000),
    Check("filmes_sem_titulo", "error",
          "SELECT count(*) FROM silver.movies WHERE primary_title IS NULL OR primary_title = ''",
          "==", 0),
    Check("ratings_volume_minimo", "error",
          "SELECT count(*) FROM silver.ratings_history WHERE snapshot_date = %(sd)s", ">=", 100_000),
    Check("ratings_fora_do_intervalo", "error",
          """SELECT count(*) FROM silver.ratings_history
             WHERE snapshot_date = %(sd)s
               AND (average_rating NOT BETWEEN 1 AND 10 OR num_votes <= 0)""", "==", 0),
    # Se o snapshot de hoje encolheu mais de 10% vs. o anterior, algo deu errado na fonte
    Check("ratings_variacao_vs_snapshot_anterior", "error",
          """WITH cur AS (SELECT count(*) n FROM silver.ratings_history WHERE snapshot_date = %(sd)s),
                  prev AS (SELECT count(*) n FROM silver.ratings_history
                           WHERE snapshot_date = (SELECT max(snapshot_date) FROM silver.ratings_history
                                                  WHERE snapshot_date < %(sd)s))
             SELECT COALESCE(cur.n::numeric / NULLIF(prev.n, 0), 1) FROM cur, prev""", ">=", 0.9),
    Check("votos_diminuiram_pct", "warn",
          """SELECT COALESCE(100.0 * count(*) FILTER (WHERE c.num_votes < p.num_votes)
                             / NULLIF(count(*), 0), 0)
             FROM silver.ratings_history c
             JOIN silver.ratings_history p
               ON p.tconst = c.tconst
              AND p.snapshot_date = (SELECT max(snapshot_date) FROM silver.ratings_history
                                     WHERE snapshot_date < %(sd)s)
             WHERE c.snapshot_date = %(sd)s""", "<=", 5),
    Check("filmes_sem_genero_pct", "warn",
          """SELECT 100.0 * count(*) FILTER (WHERE genres IS NULL) / NULLIF(count(*), 0)
             FROM silver.movies""", "<=", 15),
    Check("diretores_sem_cadastro", "warn",
          """SELECT count(DISTINCT d.nconst) FROM silver.movie_directors d
             LEFT JOIN silver.people p USING (nconst) WHERE p.nconst IS NULL""", "<=", 1_000),
]


def run_checks(snapshot_date: str) -> dict:
    results, blocking = [], []
    with dw_transaction() as cur:
        for chk in CHECKS:
            cur.execute(chk.sql, {"sd": snapshot_date})
            observed = float(cur.fetchone()[0] or 0)
            passed = OPS[chk.op](observed, chk.threshold)
            cur.execute("""
                INSERT INTO meta.quality_checks
                    (snapshot_date, check_name, severity, observed, rule, passed, checked_at)
                VALUES (%s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (snapshot_date, check_name) DO UPDATE SET
                    severity = EXCLUDED.severity, observed = EXCLUDED.observed,
                    rule = EXCLUDED.rule, passed = EXCLUDED.passed, checked_at = now()
            """, (snapshot_date, chk.name, chk.severity, observed, chk.rule, passed))
            status = "OK " if passed else ("FALHOU" if chk.severity == "error" else "AVISO")
            log.info("[%s] %-40s observado=%-14g regra: %s", status, chk.name, observed, chk.rule)
            results.append({"check": chk.name, "observed": observed, "passed": passed})
            if not passed and chk.severity == "error":
                blocking.append(chk.name)

    # Fora da transação: os resultados já foram gravados para auditoria
    if blocking:
        raise AirflowFailException(f"Checks de qualidade reprovados: {blocking}")
    return {"total": len(results), "reprovados_warn": sum(not r["passed"] for r in results)}
