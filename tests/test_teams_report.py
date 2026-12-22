"""Run with python -m unittest discover -s tests -p test_teams_report.py."""
from datetime import date
from pathlib import Path
import json
import sys
import unittest
from unittest.mock import patch
import types
import tempfile

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "projects/aset/transito"))
from teams_report import (MAX_CARD_BYTES, REVIEW_TYPES, daily_rows, format_count,
                          format_hours, low_hours_highlights, make_payload,
                          post_once, previous_weekday, without_accents)


class TeamsReportTest(unittest.TestCase):
    def setUp(self):
        self.day = date(2026, 12, 21)
        self.activity = pd.DataFrame({
            "Fecha": pd.to_datetime(["2026-12-21"] * 5 + ["2026-12-20",
                                      "2026-12-01", "2026-11-21", "2025-12-21"]),
            "Auditor": ["Ana", "Ana", "Beto", "Ana", "Zoe", "Carla", "Dario", "Otro mes", "Otro año"],
            "Municipio": ["Berisso", "Lanus", "Ezeiza", "Ezeiza", "Lanus", "Berisso", "Lanus", "Ezeiza", "Berisso"],
            "Tipo de Cámara": ["Semáforo", "Luces", "Buscador de patentes", "Semáforo", "Luces", "Semáforo", "Luces", "Semáforo", "Semáforo"],
            "Total": [1000, 345, 0, 50, 10, 999, 77, 9999, 9999],
            "Aceptadas": [600, 300, 0, 30, 4, 999, 77, 9999, 9999],
            "Rechazadas": [400, 45, 0, 20, 6, 0, 0, 0, 0],
        })
        self.time = pd.DataFrame({
            "Fecha": pd.to_datetime(["2026-12-21"] * 5 + ["2026-12-20"]),
            "Auditor": ["Ana", "Ana", "Beto", "Otro dominio", "Carla", "Ana"],
            "Municipio": ["Berisso", "Lanus", "Ezeiza", "Berisso", "Ezeiza", "Berisso"],
            "Total (en horas)": [1.25, 2.5, 0, 7, 2, 10],
        })

    def test_previous_weekday(self):
        self.assertEqual(previous_weekday(date(2026, 12, 21)), date(2026, 12, 18))
        self.assertEqual(previous_weekday(date(2026, 12, 22)), date(2026, 12, 21))
        self.assertEqual(previous_weekday(date(2026, 8, 3)), date(2026, 7, 31))

    def test_exact_roster_and_all_municipalities(self):
        rows, ready = daily_rows(self.activity, self.time, self.day)
        self.assertTrue(ready)
        self.assertEqual([(r["name"], r["hours"], r["fiscalized"]) for r in rows],
                         [("Ana", 3.75, 1395), ("Zoe", None, 10)])
        self.assertEqual(rows[0]["breakdown"], {"Semaforos": 1050, "Luces": 345, "Patentes": 0, "Otros": 0})
        self.assertEqual(rows[0]["semaphore_outcomes"], {"Aceptadas": 630, "Rechazadas": 420})
        self.assertEqual(rows[1]["semaphore_outcomes"], {"Aceptadas": 0, "Rechazadas": 0})
        for row in rows:
            self.assertEqual(sum(row["breakdown"].values()), row["fiscalized"])

    def test_unknown_type_preserves_total(self):
        activity = self.activity.copy()
        activity.loc[0, "Tipo de Cámara"] = "Nuevo tipo"
        rows, _ = daily_rows(activity, self.time, self.day)
        self.assertEqual(rows[0]["breakdown"]["Otros"], 1000)
        self.assertEqual(sum(rows[0]["breakdown"].values()), 1395)
        self.assertEqual(rows[0]["semaphore_outcomes"], {"Aceptadas": 30, "Rechazadas": 20})

    def test_unavailable_day_is_not_ready(self):
        _, ready = daily_rows(self.activity, self.time, date(2026, 12, 1))
        self.assertFalse(ready)

    def test_format(self):
        self.assertEqual(format_hours(3.75), "3h 45m")
        self.assertEqual(format_hours(4.999), "5h 00m")
        self.assertEqual(format_hours(0), "0h 00m")
        self.assertEqual(format_hours(None), "Sin registro")
        self.assertEqual(format_count(1345), "1.345 fiscalizadas")
        self.assertEqual(format_count(None), "Sin registro de actividad")

    def test_payload_no_team_totals(self):
        rows, _ = daily_rows(self.activity, self.time, self.day)
        payload = make_payload(rows, self.day)
        self.assertEqual(payload["type"], "message")
        card = payload["attachments"][0]["content"]
        self.assertEqual(card["type"], "AdaptiveCard")
        groups = [section for section in card["body"] if section["type"] == "ColumnSet"]
        self.assertEqual([len(g["columns"]) for g in groups], [3])
        self.assertEqual(
            groups[0]["columns"][0]["items"][1]["text"], "🔴 3h 45m"
        )
        self.assertEqual(groups[0]["columns"][0]["items"][2]["text"], "1.395 fiscalizadas")
        self.assertEqual(groups[0]["columns"][0]["items"][3]["text"], "Semaforos: 1.050")
        self.assertEqual(groups[0]["columns"][0]["items"][4]["text"], "Aceptadas: 630")
        self.assertEqual(groups[0]["columns"][0]["items"][5]["text"], "Rechazadas: 420")
        self.assertEqual(groups[0]["columns"][0]["items"][6]["text"], "Luces: 345")
        self.assertEqual(groups[0]["columns"][0]["items"][7]["text"], "Patentes: 0")
        self.assertEqual(groups[0]["columns"][1]["items"][1]["text"], "🟢 Sin registro")
        self.assertEqual(groups[0]["columns"][1]["style"], "good")
        self.assertEqual(card["actions"][0]["title"], "Consultar Tessa")
        self.assertFalse(any(x in str(card) for x in ["Promedio", "Total del equipo"]))

    def test_rank_and_accents(self):
        breakdown = dict.fromkeys(REVIEW_TYPES, 1)
        rows = [{"name": name, "hours": hours, "fiscalized": 4, "breakdown": breakdown,
                 "semaphore_outcomes": {"Aceptadas": 1, "Rechazadas": 0}}
                for name, hours in [("José Álvarez", 5), ("Ágata", 4), ("César", 2),
                                    ("Dario", 1), ("Elena", 1), ("Fabián", None)]]
        self.assertEqual(low_hours_highlights(rows), {"Dario": "Attention", "Elena": "Warning", "César": "Warning"})
        card = make_payload(rows, self.day)["attachments"][0]["content"]
        columns = [col for section in card["body"] if section["type"] == "ColumnSet" for col in section["columns"]]
        self.assertEqual([col["items"][0]["text"] for col in columns],
                         ["Agata", "Cesar", "Dario", "Elena", "Fabian", "Jose Alvarez"])
        self.assertEqual(columns[0]["items"][1]["color"], "Good")
        self.assertEqual(columns[1]["items"][1]["color"], "Warning")
        self.assertEqual(columns[2]["items"][1]["color"], "Attention")
        self.assertEqual(columns[2]["items"][1]["text"], "🔴 1h 00m")
        self.assertEqual(columns[3]["items"][1]["color"], "Warning")
        self.assertEqual(columns[4]["items"][1]["color"], "Good")
        self.assertEqual(columns[5]["items"][1]["color"], "Good")
        self.assertEqual(without_accents("ÁÉÍÓÚñ"), "AEIOUn")

    def test_large_roster_keeps_every_auditor(self):
        rows = [{"name": f"Auditor de prueba {i:03}", "hours": 4.5, "fiscalized": 1234,
                 "breakdown": {"Semaforos": 1000, "Luces": 200, "Patentes": 34, "Otros": 0},
                 "semaphore_outcomes": {"Aceptadas": 650, "Rechazadas": 350}}
                for i in range(100)]
        payload = make_payload(list(reversed(rows)), self.day)
        self.assertGreater(len(payload["attachments"]), 1)
        displayed = []
        colors = []
        for i, attachment in enumerate(payload["attachments"]):
            self.assertEqual("actions" in attachment["content"], i == len(payload["attachments"]) - 1)
            self.assertLessEqual(len(json.dumps(attachment, ensure_ascii=True).encode()), MAX_CARD_BYTES)
            for section in attachment["content"]["body"]:
                if section["type"] == "ColumnSet":
                    displayed.extend(col["items"][0]["text"] for col in section["columns"] if col["items"])
                    colors.extend(col["items"][1]["color"] for col in section["columns"] if col["items"])
        self.assertEqual(displayed, [row["name"] for row in rows])
        self.assertEqual(colors.count("Attention"), 1)
        self.assertEqual(colors.count("Warning"), 2)
        self.assertEqual(colors.count("Good"), 97)

    def test_missing_activity_is_not_zero(self):
        rows, ready = daily_rows(self.activity, self.time, date(2026, 12, 2))
        self.assertFalse(ready)
        self.assertEqual(rows, [])

    def test_no_activity_excluded_even_with_recorded_hours(self):
        activity = self.activity.copy()
        activity.loc[activity["Fecha"].eq(pd.Timestamp(self.day)), ["Total", "Aceptadas", "Rechazadas"]] = 0
        rows, ready = daily_rows(activity, self.time, self.day)
        self.assertTrue(ready)
        self.assertEqual(rows, [])
        with self.assertRaisesRegex(ValueError, "No hay auditores con actividad"):
            make_payload(rows, self.day)

    def test_active_zero_hours_still_ranked(self):
        activity = self.activity.copy()
        activity.loc[2, ["Total", "Aceptadas"]] = 1
        rows, _ = daily_rows(activity, self.time, self.day)
        self.assertEqual([row["name"] for row in rows], ["Ana", "Beto", "Zoe"])
        self.assertEqual(low_hours_highlights(rows), {"Beto": "Attention", "Ana": "Warning"})

    def test_send_marker_prevents_duplicate(self):
        class RequestException(Exception):
            pass

        from unittest.mock import Mock
        post = Mock(return_value=types.SimpleNamespace(status_code=202))
        fake = types.SimpleNamespace(post=post, RequestException=RequestException)
        with patch.dict(sys.modules, {"requests": fake}), tempfile.TemporaryDirectory() as tmp:
            marker = Path(tmp) / "sent.json"
            post_once("https://example.invalid/workflow", {}, marker)
            self.assertIn("accepted", marker.read_text())
            with self.assertRaises(RuntimeError):
                post_once("https://example.invalid/workflow", {}, marker)
            self.assertEqual(post.call_count, 1)

    def test_ambiguous_send_is_not_retried(self):
        class RequestException(Exception):
            pass

        from unittest.mock import Mock
        post = Mock(side_effect=RequestException("secret-token"))
        fake = types.SimpleNamespace(post=post, RequestException=RequestException)
        with patch.dict(sys.modules, {"requests": fake}), tempfile.TemporaryDirectory() as tmp:
            marker = Path(tmp) / "sent.json"
            with self.assertRaisesRegex(RuntimeError, "No se confirmó") as error:
                post_once("https://example.invalid/workflow", {}, marker)
            self.assertNotIn("secret-token", str(error.exception))
            self.assertTrue(marker.exists())
            with self.assertRaises(RuntimeError):
                post_once("https://example.invalid/workflow", {}, marker)
            self.assertEqual(post.call_count, 1)


if __name__ == "__main__":
    unittest.main()
