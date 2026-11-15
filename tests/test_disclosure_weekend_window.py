"""Tests for Friday/Thursday disclosure windows when opened on weekends."""

import datetime
import pathlib
import unittest
from unittest.mock import patch

import pandas as pd


ROOT = pathlib.Path(__file__).resolve().parents[1]
FRIDAY = datetime.date(2026, 11, 13)
THURSDAY = datetime.date(2026, 11, 12)


def load_helpers():
    source = (ROOT / "app.py").read_text(encoding="utf-8")
    source = source.split("# ========= UI =========", 1)[0]
    namespace = {}
    exec(compile(source, str(ROOT / "app.py"), "exec"), namespace)
    return namespace


class FakeResponse:
    status_code = 200

    def __init__(self, items):
        self.items = items

    def raise_for_status(self):
        return None

    def json(self):
        return {"items": self.items}


def make_row(date, suffix, *, code="79700"):
    return {
        "company_code": code,
        "title": f"開示 {suffix}",
        "document_url": f"https://www.release.tdnet.info/inbs/{suffix}.pdf",
        "pubdate": f"{date.isoformat()} 15:30:00",
    }


class DisclosureWeekendWindowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ns = load_helpers()

    def target_dates(self, current_date):
        return self.ns["_determine_disclosure_target_dates"](
            pd.DataFrame(), pd.DataFrame(), jst_today=current_date
        )

    def test_friday_uses_friday_and_thursday(self):
        self.assertEqual(self.target_dates(FRIDAY), {FRIDAY, THURSDAY})

    def test_saturday_uses_friday_and_thursday(self):
        self.assertEqual(
            self.target_dates(datetime.date(2026, 11, 14)),
            {FRIDAY, THURSDAY},
        )

    def test_sunday_uses_friday_and_thursday(self):
        self.assertEqual(
            self.target_dates(datetime.date(2026, 11, 15)),
            {FRIDAY, THURSDAY},
        )

    def test_monday_uses_monday_and_previous_friday(self):
        self.assertEqual(
            self.target_dates(datetime.date(2026, 11, 16)),
            {datetime.date(2026, 11, 16), FRIDAY},
        )

    def test_tuesday_uses_tuesday_and_monday(self):
        self.assertEqual(
            self.target_dates(datetime.date(2026, 11, 17)),
            {datetime.date(2026, 11, 17), datetime.date(2026, 11, 16)},
        )

    def test_year_boundary_only_skips_weekends(self):
        self.assertEqual(
            self.target_dates(datetime.date(2027, 1, 2)),
            {datetime.date(2027, 1, 1), datetime.date(2026, 12, 31)},
        )

    def test_provider_rows_are_filtered_to_weekday_window(self):
        weekend = make_row(datetime.date(2026, 11, 15), "sunday")
        friday = make_row(FRIDAY, "friday")
        thursday = make_row(THURSDAY, "thursday")
        old = make_row(datetime.date(2026, 11, 11), "old")
        df = pd.DataFrame([weekend, friday, thursday, old])
        selected = self.ns["_filter_code_backfill_to_target_dates"](
            df, self.target_dates(datetime.date(2026, 11, 15))
        )
        self.assertEqual(
            set(selected["document_url"]),
            {friday["document_url"], thursday["document_url"]},
        )

    def test_weekend_attaches_both_days_dedupes_and_colours_correctly(self):
        weekend = make_row(datetime.date(2026, 11, 15), "sunday")
        friday = make_row(FRIDAY, "friday")
        thursday = make_row(THURSDAY, "thursday")
        official_called_with = []

        def fake_get(url, **_kwargs):
            if "today.json2" in url:
                return FakeResponse([weekend, friday])
            if "yesterday.json2" in url:
                return FakeResponse([])
            if "webapi.yanoshin.jp" in url:
                return FakeResponse([thursday])
            raise AssertionError(f"Unexpected URL: {url}")

        def fake_official(dates, **_kwargs):
            official_called_with.append(set(dates))
            items = [
                {**row, "code": "7970", "source_tag": "tdnet_official"}
                for row in (friday, thursday)
            ]
            return pd.DataFrame(items), self.ns["_empty_tdnet_official_diag"]()

        with (
            patch.object(self.ns["requests"], "get", side_effect=fake_get),
            patch.dict(self.ns, {"_fetch_tdnet_official_for_dates": fake_official}),
        ):
            out, error = self.ns["safe_attach_disclosures"](
                pd.DataFrame([{"code": "7970", "name": "信越ポリマー"}]),
                jst_today=datetime.date(2026, 11, 15),
            )

        self.assertIsNone(error)
        self.assertEqual(official_called_with, [{FRIDAY, THURSDAY}])
        self.assertEqual(out.attrs["yanoshin_debug_info"]["target_dates"], ["2026-11-13", "2026-11-12"])
        self.assertEqual(int(out.loc[0, "開示件数"]), 2)
        links = {item["url"] for item in out.loc[0, "_開示上位5"]}
        self.assertEqual(links, {friday["document_url"], thursday["document_url"]})
        titles = [item["title"] for item in out.loc[0, "_開示上位5"]]
        self.assertEqual(sum(title.startswith("🟦 ") for title in titles), 1)
        self.assertEqual(sum(title.startswith("🟨 ") for title in titles), 1)
        self.assertTrue(all("sunday" not in title for title in titles))


if __name__ == "__main__":
    unittest.main()
