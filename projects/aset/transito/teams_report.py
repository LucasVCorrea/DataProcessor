"""Build and deliver Tessa's daily review-time and fiscalization cards."""

from datetime import date, datetime, timedelta
import json
import math
from pathlib import Path
from time import time
import unicodedata
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

ARGENTINA = ZoneInfo("America/Argentina/Buenos_Aires")
ACTIVITY_FILE = "activity_reviewers_detail.parquet"
TIME_FILE = "review_time_detail.parquet"
DASHBOARD_URL = "https://plataforma-gestionpublica.com/tessa/"
REVIEW_TYPES = ("Semaforos", "Luces", "Patentes", "Otros")
# Teams has a per-message size limit. Leave room for the Workflow envelope
# and split only if required; the template posts every attachment separately.
MAX_CARD_BYTES = 22 * 1024


def previous_weekday(day: date) -> date:
    """Previous Monday–Friday date; Mondays report Friday."""
    day -= timedelta(days=1)
    while day.weekday() >= 5:
        day -= timedelta(days=1)
    return day


def daily_rows(activity, review_time, report_date: date):
    """Mirror Tessa's monthly auditor selector and daily heatmap aggregation."""
    import pandas as pd

    required = {"Fecha", "Auditor"}
    if not (required | {"Total", "Aceptadas", "Rechazadas", "Tipo de Cámara"}).issubset(activity.columns):
        raise ValueError("Faltan columnas en el detalle de actividad de Tessa.")
    if not (required | {"Total (en horas)"}).issubset(review_time.columns):
        raise ValueError("Faltan columnas en el detalle de horas de Tessa.")

    day = pd.Timestamp(report_date)
    activity_dates = pd.to_datetime(activity["Fecha"], errors="raise").dt.normalize()
    time_dates = pd.to_datetime(review_time["Fecha"], errors="raise").dt.normalize()

    # The Auditores screen populates its selector from the selected year/month
    # of activity_reviewers_detail (already filtered to UNLaM in the ETL).
    month = activity.loc[
        (activity_dates.dt.year == day.year) & (activity_dates.dt.month == day.month),
        "Auditor",
    ]
    roster = sorted({str(name) for name in month.dropna().unique() if str(name).strip()})
    if not roster:
        raise ValueError("No hay auditores de Tessa para el mes del reporte.")

    # Deliberately do not filter by Municipio, camera type or review level.
    daily = review_time.loc[
        time_dates.eq(day) & review_time["Auditor"].isin(roster),
        ["Auditor", "Total (en horas)"],
    ].copy()
    daily["Total (en horas)"] = pd.to_numeric(
        daily["Total (en horas)"], errors="raise"
    )
    if daily["Total (en horas)"].dropna().map(
        lambda hours: not math.isfinite(float(hours)) or hours < 0
    ).any():
        raise ValueError("El detalle contiene horas inválidas para el día solicitado.")

    totals = daily.groupby("Auditor", observed=True)["Total (en horas)"].sum(min_count=1)

    # Same "Total Fiscalizadas" metric as the Tessa Auditores screen:
    # sum Total across all municipalities, types, and levels on this date.
    daily_activity = activity.loc[
        activity_dates.eq(day) & activity["Auditor"].isin(roster),
        ["Auditor", "Total", "Aceptadas", "Rechazadas", "Tipo de Cámara"],
    ].copy()
    for column in ("Total", "Aceptadas", "Rechazadas"):
        daily_activity[column] = pd.to_numeric(daily_activity[column], errors="raise")
        if daily_activity[column].isna().any() or daily_activity[column].map(
            lambda count: not math.isfinite(float(count)) or count < 0 or not float(count).is_integer()
        ).any():
            raise ValueError(f"El detalle contiene cantidades inválidas en {column}.")
    fiscalized = daily_activity.groupby("Auditor", observed=True)["Total"].sum()
    daily_activity["review_type"] = daily_activity["Tipo de Cámara"].map(review_type)
    by_type = daily_activity.groupby(["Auditor", "review_type"], observed=True)["Total"].sum()
    semaphore = daily_activity.loc[daily_activity["review_type"].eq("Semaforos")].groupby(
        "Auditor", observed=True
    )[["Aceptadas", "Rechazadas"]].sum()
    activity_available = bool(activity_dates.eq(day).any())
    rows = []
    for name in roster:
        count = int(fiscalized.get(name, 0))
        # Only reviewers who actually fiscalized on the selected day are shown.
        if count <= 0:
            continue
        value = totals.get(name)
        hours = None if pd.isna(value) else float(value)
        breakdown = {kind: int(by_type.get((name, kind), 0)) for kind in REVIEW_TYPES}
        outcomes = {column: int(semaphore[column].get(name, 0))
                    for column in ("Aceptadas", "Rechazadas")}
        rows.append({"name": name, "hours": hours, "fiscalized": count,
                     "breakdown": breakdown, "semaphore_outcomes": outcomes})
    rows.sort(key=auditor_name_key)
    # A missing day in either source is not evidence of an absence.
    ready = bool(activity_available and time_dates.eq(day).any())
    return rows, ready


def format_hours(hours: float | None) -> str:
    if hours is None:
        return "Sin registro"
    h, m = divmod(round(hours * 60), 60)
    return f"{h}h {m:02d}m"


def without_accents(value: str) -> str:
    """Display-safe labels, not used to join or filter auditor identities."""
    return "".join(c for c in unicodedata.normalize("NFD", value) if not unicodedata.combining(c))


def auditor_name_key(row):
    """Alphabetical order of the displayed names, with deterministic ties."""
    name = row["name"]
    return without_accents(name).casefold(), name


def review_type(value) -> str:
    return {
        "semaforo": "Semaforos",
        "semaforos": "Semaforos",
        "semaforo rojo": "Semaforos",
        "luces": "Luces",
        "luces bajas": "Luces",
        "buscador de patentes": "Patentes",
        "patentes": "Patentes",
    }.get(without_accents(str(value)).strip().casefold(), "Otros")


def text_block(value: str, **options):
    return {"type": "TextBlock", "text": without_accents(value), "wrap": True, **options}


def format_count(count: int | None) -> str:
    if count is None:
        return "Sin registro de actividad"
    return f"{count:,}".replace(",", ".") + " fiscalizadas"


def low_hours_highlights(rows):
    """Rank only recorded durations; ties are resolved by auditor name."""
    recorded = sorted(
        (row for row in rows if row["hours"] is not None),
        key=lambda row: (row["hours"], auditor_name_key(row)),
    )
    return {row["name"]: ("Attention" if i == 0 else "Warning")
            for i, row in enumerate(recorded[:3])}


def make_card(rows, report_date: date, part=None, highlights=None, show_link=True):
    """Render three individual auditor cards per row, without team totals."""
    if highlights is None:
        highlights = low_hours_highlights(rows)
    body = [
        text_block("TESSA | Fiscalizacion", size="Large", weight="Bolder", color="Accent"),
        text_block("Actividad por auditor", size="Medium", weight="Bolder"),
        text_block(
            f"Dia {report_date:%d/%m/%Y}" + (f" - Parte {part[0]}/{part[1]}" if part else ""),
            isSubtle=True,
            spacing="Small",
        ),
    ]
    for offset in range(0, len(rows), 3):
        columns = []
        for row in rows[offset:offset + 3]:
            recorded = row["hours"] is not None
            color = highlights.get(row["name"], "Good")
            prefix = {"Attention": "🔴 ", "Warning": "🟠 ", "Good": "🟢 "}[color]
            breakdown = row["breakdown"]
            detail = []
            if breakdown is not None:
                for kind in REVIEW_TYPES:
                    if kind == "Otros" and not breakdown[kind]:
                        continue
                    detail.append(text_block(
                        f"{kind}: {breakdown[kind]:,}".replace(",", "."),
                        horizontalAlignment="Center", size="Small", spacing="None",
                    ))
                    if kind == "Semaforos":
                        for outcome in ("Aceptadas", "Rechazadas"):
                            detail.append(text_block(
                                f"{outcome}: {row['semaphore_outcomes'][outcome]:,}".replace(",", "."),
                                horizontalAlignment="Center", size="Small", spacing="None",
                                isSubtle=True,
                            ))
            columns.append({
                "type": "Column",
                "width": "stretch",
                "style": {"Attention": "attention", "Warning": "warning", "Good": "good"}[color],
                "verticalContentAlignment": "Center",
                "items": [
                    text_block(row["name"], horizontalAlignment="Center", weight="Bolder"),
                    text_block(
                        prefix + format_hours(row["hours"]),
                        horizontalAlignment="Center",
                        weight="Bolder",
                        size="Medium",
                        color=color,
                        isSubtle=not recorded,
                    ),
                    text_block(
                        format_count(row["fiscalized"]),
                        horizontalAlignment="Center",
                        spacing="Small",
                        weight="Bolder",
                    ),
                    *detail,
                ],
            })
        # Preserve card widths when the final row has fewer than three auditors.
        columns.extend({"type": "Column", "width": "stretch", "items": []}
                       for _ in range(3 - len(columns)))
        body.append({"type": "ColumnSet", "columns": columns, "spacing": "Medium"})
    card = {
        "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
        "type": "AdaptiveCard",
        "version": "1.2",
        "body": body,
    }
    if show_link:
        card["actions"] = [{"type": "Action.OpenUrl", "title": "Consultar Tessa", "url": DASHBOARD_URL}]
    return card


def make_payload(rows, report_date: date):
    """Keep every auditor visible and split oversized cards by complete rows."""
    if not rows:
        raise ValueError("No hay auditores con actividad en la fecha solicitada.")
    rows = sorted(rows, key=auditor_name_key)
    highlights = low_hours_highlights(rows)

    def attachment(card):
        return {
            "contentType": "application/vnd.microsoft.card.adaptive",
            "contentUrl": None,
            "content": card,
        }

    def fits(candidate):
        # Reserve space for the final part label; count escaped JSON bytes.
        card = make_card(candidate, report_date, part=(9999, 9999), highlights=highlights)
        return len(json.dumps(attachment(card), ensure_ascii=True).encode()) <= MAX_CARD_BYTES

    pages = []
    page = []
    for offset in range(0, len(rows), 3):
        group = rows[offset:offset + 3]
        if not fits(page + group):
            if not page or not fits(group):
                raise ValueError("Una fila de auditores supera el tamaño de tarjeta permitido.")
            pages.append(page)
            page = []
        page.extend(group)
    if page:
        pages.append(page)

    return {
        "type": "message",
        "attachments": [
            attachment(make_card(
                page, report_date, (index, len(pages)) if len(pages) > 1 else None,
                highlights=highlights, show_link=index == len(pages),
            ))
            for index, page in enumerate(pages, 1)
        ],
    }


def read_sources(data_dir: Path, max_age_seconds: int = 3 * 3600):
    """Read the same two processed files used by Tessa, checking for changes."""
    import pandas as pd

    paths = [data_dir / ACTIVITY_FILE, data_dir / TIME_FILE]
    before = [path.stat() for path in paths]
    frames = [pd.read_parquet(path) for path in paths]
    after = [path.stat() for path in paths]
    if [(s.st_mtime_ns, s.st_size) for s in before] != [
        (s.st_mtime_ns, s.st_size) for s in after
    ]:
        raise RuntimeError("Los datos cambiaron durante la lectura; repetir el reporte.")
    fresh = all(0 <= time() - stat.st_mtime <= max_age_seconds for stat in after)
    return frames[0], frames[1], fresh


def write_json(path: Path, data):
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(data, ensure_ascii=True, indent=2), encoding="utf-8")
    temp.replace(path)


def post_once(webhook_url: str, payload, marker: Path):
    """Avoid double publication, including after an ambiguous network failure."""
    import requests

    parsed = urlsplit(webhook_url)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("Configurar una URL HTTPS válida para Workflows, como secreto.")

    marker.parent.mkdir(parents=True, exist_ok=True)
    attempt = datetime.now(ARGENTINA).isoformat()
    try:
        with marker.open("x", encoding="utf-8") as f:
            json.dump({"status": "attempted", "at": attempt}, f)
    except FileExistsError:
        raise RuntimeError(
            "Ya existe un intento para esta fecha. Revisar Teams antes de reenviar."
        ) from None

    try:
        response = requests.post(
            webhook_url, json=payload, timeout=(10, 30), allow_redirects=False
        )
    except requests.RequestException:
        # Do not expose the URL/token in logs and do not retry unclear outcomes.
        raise RuntimeError(
            "No se confirmó la entrega. Revisar Teams antes de reenviar."
        ) from None
    if not 200 <= response.status_code < 300:
        raise RuntimeError(
            f"Workflows devolvió HTTP {response.status_code}. Revisar el intento."
        )
    write_json(marker, {"status": "accepted", "at": attempt, "http": response.status_code})


def main():
    """Generate the real-data payload without posting anything to Teams."""
    import argparse
    import sys

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("/data/transito"))
    parser.add_argument("--report-date", type=date.fromisoformat)
    parser.add_argument("--output", type=Path, help="Write the JSON payload to a file.")
    parser.add_argument("--allow-stale", action="store_true", help="Historical previews only.")
    args = parser.parse_args()
    today = datetime.now(ARGENTINA).date()
    target = args.report_date or previous_weekday(today)
    if target >= today:
        parser.error("El reporte debe corresponder a un día anterior.")
    activity, review_time, fresh = read_sources(args.data_dir)
    rows, ready = daily_rows(activity, review_time, target)
    if not ready:
        parser.error("Falta la fecha solicitada en uno de los dos parquets.")
    if not fresh and not args.allow_stale:
        parser.error("Los parquets tienen más de tres horas; actualizar transito_dag primero.")
    if not fresh:
        print("Aviso: datos históricos/desactualizados; solo vista previa.", file=sys.stderr)
    payload = make_payload(rows, target)
    if args.output:
        write_json(args.output, payload)
    else:
        # ASCII escaping prevents PowerShell/console encoding issues on Windows.
        print(json.dumps(payload, ensure_ascii=True))


if __name__ == "__main__":
    main()
