"""Daily Tessa report for Teams. Disabled for delivery until explicitly enabled."""

from datetime import date, datetime
import logging
from pathlib import Path

import pendulum
from airflow.sdk import DAG, Variable, get_current_context
from airflow.providers.standard.operators.python import PythonOperator

log = logging.getLogger(__name__)
TIMEZONE = "America/Argentina/Buenos_Aires"


def report_reviewer_hours():
    from aset.transito.teams_report import (
        ARGENTINA, daily_rows, make_payload, post_once, previous_weekday,
        read_sources, write_json,
    )

    context = get_current_context()
    run = context["dag_run"]
    conf = run.conf or {}
    now = datetime.now(ARGENTINA)
    manual = getattr(run.run_type, "value", run.run_type) == "manual"
    scheduled_end = context.get("data_interval_end") or now
    scheduled_day = scheduled_end.astimezone(ARGENTINA).date()
    target = previous_weekday(now.date() if manual else scheduled_day)
    # An explicit date is useful for previewing an older report.
    if manual and conf.get("report_date"):
        target = date.fromisoformat(conf["report_date"])
    if target >= now.date():
        raise ValueError("El reporte debe corresponder a un día anterior.")

    data_dir = Path(Variable.get("tessa_report_data_dir", default="/data/transito"))
    output = data_dir / "teams_reports"
    activity, review_time, fresh = read_sources(data_dir)
    rows, ready = daily_rows(activity, review_time, target)
    if not ready:
        raise RuntimeError("Falta la fecha solicitada en uno de los dos parquets.")
    if not rows:
        log.info("No hay auditores con actividad el %s. No se envió el reporte.", target)
        return
    payload = make_payload(rows, target)
    preview = output / f"auditores_{target.isoformat()}.json"
    write_json(preview, payload)
    log.info("Vista previa generada en %s (%s auditores).", preview, len(rows))

    enabled = str(Variable.get("tessa_teams_send_enabled", default="false")).lower() == "true"
    if not enabled or (manual and conf.get("publish") is not True):
        log.info("Modo vista previa: no se envió el reporte a Teams.")
        return
    if target != previous_weekday(now.date()) or now.weekday() >= 5:
        raise ValueError("El envío solo se permite para el día hábil anterior.")
    if not manual and scheduled_day != now.date():
        raise ValueError("Ejecución programada fuera del día previsto: no se envió.")
    if not ready or not fresh:
        raise RuntimeError(
            "Datos incompletos o desactualizados para el día solicitado. No se envió."
        )
    webhook = Variable.get("tessa_teams_webhook_secret", default="")
    if not webhook:
        raise ValueError("Falta configurar el secreto tessa_teams_webhook_secret.")
    post_once(webhook, payload, output / f"auditores_{target.isoformat()}.sent.json")
    log.info("Workflows aceptó el reporte del %s.", target)


tessa_teams_daily_report = DAG(
    dag_id="tessa_teams_daily_report",
    start_date=pendulum.datetime(2026, 1, 1, tz=TIMEZONE),
    schedule="0 11 * * 1-5",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    tags=["tessa", "transito", "teams"],
)

PythonOperator(
    task_id="build_and_publish_daily_report",
    python_callable=report_reviewer_hours,
    # Workflows may have accepted the message even if the HTTP response is lost.
    retries=0,
    dag=tessa_teams_daily_report,
)
