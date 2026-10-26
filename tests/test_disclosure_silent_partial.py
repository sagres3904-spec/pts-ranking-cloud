"""Regression cases for HTTP-200 responses with silently missing disclosures."""

import datetime
import html
import pathlib
import unittest
from unittest.mock import patch

import pandas as pd


TODAY = datetime.date(2026, 10, 26)
YESTERDAY = TODAY - datetime.timedelta(days=1)
BASE_URL = "https://www.release.tdnet.info/inbs/"


def load_helpers():
    app_path = pathlib.Path(__file__).resolve().parents[1] / "app.py"
    source = app_path.read_text(encoding="utf-8").split("# ========= UI =========", 1)[0]
    namespace = {}
    exec(compile(source, str(app_path), "exec"), namespace)
    return namespace


class FakeResponse:
    def __init__(self, payload=None, text="", status_code=200):
        self.payload = payload
        self.text = text
        self.status_code = status_code
        self.encoding = "utf-8"
        self.apparent_encoding = "utf-8"

    def json(self):
        return self.payload

    def raise_for_status(self):
        if self.status_code >= 400:
            import requests

            raise requests.exceptions.HTTPError(f"HTTP {self.status_code}", response=self)


def document(code, document_id, time="15:30", date=TODAY, title=None):
    return {
        "company_code": code,
        "title": title or f"開示 {document_id}",
        "document_url": f"{BASE_URL}{document_id}.pdf",
        "pubdate": f"{date.isoformat()} {time}:00",
    }


def main_html(dates):
    options = "".join(
        f'<option value="I_list_001_{d:%Y%m%d}.html">{d.isoformat()}</option>' for d in dates
    )
    return f'<select name="daylist">{options}</select>'


def day_html(date, documents, page_count=1):
    if not documents:
        return '<div id="kaiji-info-box-top">開示された情報はありません</div>'
    pager = "".join(
        f'<div onclick="pagerLink(\'I_list_{page:03d}_{date:%Y%m%d}.html\')">{page}</div>'
        for page in range(1, page_count + 1)
    )
    rows = "".join(
        "<tr>"
        f"<td>{row['pubdate'][11:16]}</td>"
        f"<td>{html.escape(row['company_code'])}</td><td>テスト銘柄</td>"
        f'<td><a href="{html.escape(row["document_url"])}">{html.escape(row["title"])}</a></td>'
        "</tr>"
        for row in documents
    )
    return f'{pager}<table id="main-list-table">{rows}</table>'


class SilentPartialDisclosureTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.ns = load_helpers()

    def setUp(self):
        self.ns["_fetch_tdnet_official_for_dates_cached"].clear()
        self.requested = []
        self.today_items = []
        self.yesterday_items = []
        self.code_items = []
        self.pages = {TODAY: [[]], YESTERDAY: [[]]}
        self.fail_page_urls = set()

    def response(self, url, **_kwargs):
        self.requested.append(url)
        if "webapi.yanoshin.jp" in url:
            if "today.json2" in url:
                items = self.today_items
            elif "yesterday.json2" in url:
                items = self.yesterday_items
            else:
                items = self.code_items
            return FakeResponse({"items": [{"Tdnet": item} for item in items]})
        if url in self.fail_page_urls:
            return FakeResponse(status_code=503)
        if url == self.ns["TDNET_OFFICIAL_MAIN_URL"]:
            return FakeResponse(text=main_html(self.pages))
        for date, pages in self.pages.items():
            for page_number, documents in enumerate(pages, start=1):
                if url == f"{BASE_URL}I_list_{page_number:03d}_{date:%Y%m%d}.html":
                    return FakeResponse(text=day_html(date, documents, page_count=len(pages)))
        raise AssertionError(f"unexpected request: {url}")

    def attach(self, codes=("7970",), date=TODAY):
        candidates = pd.DataFrame({"code": list(codes)})
        with patch.object(self.ns["requests"], "get", side_effect=self.response):
            return self.ns["safe_attach_disclosures"](candidates, jst_today=date)

    def test_http_200_other_company_and_old_code_results_still_get_official(self):
        self.today_items = [document("18140", "third-party-only", time="15:00")]
        self.code_items = [document("79700", "old", date=datetime.date(2026, 10, 22))]
        self.pages[TODAY] = [[document("79700", "earnings"), document("79700", "dividend")]]

        out, error = self.attach()

        self.assertIsNone(error)
        self.assertEqual(int(out.loc[0, "開示件数"]), 2)
        self.assertEqual(out.attrs["disclosure_provider"], "mixed")
        self.assertIn(f"{BASE_URL}I_list_001_20261026.html", self.requested)
        self.assertNotIn("old.pdf", " ".join(out.loc[0, "PDFリンク1":"PDFリンク3"].astype(str)))

    def test_same_candidate_earlier_pdf_does_not_hide_later_missing_pdf(self):
        earlier = document("79700", "earlier", time="13:00")
        later = document("79700", "later", time="16:00")
        self.today_items = [earlier]
        self.code_items = [earlier]
        self.pages[TODAY] = [[later, earlier]]

        out, error = self.attach()

        self.assertIsNone(error)
        self.assertEqual(int(out.loc[0, "開示件数"]), 2)
        urls = {item["url"] for item in out.loc[0, "_開示上位5"]}
        self.assertEqual(urls, {earlier["document_url"], later["document_url"]})

    def test_stale_provider_dates_cannot_shift_official_window(self):
        self.today_items = [document("79700", "stale-today", date=datetime.date(2026, 10, 22))]
        self.yesterday_items = [document("79700", "stale-yesterday", date=datetime.date(2026, 10, 21))]
        self.code_items = [document("79700", "future", date=datetime.date(2026, 10, 27))]
        current = document("79700", "current")
        self.pages[TODAY] = [[current]]

        out, _error = self.attach()

        self.assertEqual(int(out.loc[0, "開示件数"]), 1)
        self.assertEqual(out.loc[0, "PDFリンク1"], current["document_url"])
        self.assertEqual(out.attrs["tdnet_official_diag"]["attempt_dates"], ["2026-10-26", "2026-10-25"])

    def test_missing_today_does_not_relabel_yesterday_as_today(self):
        yesterday = document("79700", "yesterday", date=YESTERDAY)
        self.yesterday_items = [yesterday]
        self.pages[YESTERDAY] = [[yesterday]]

        out, error = self.attach()

        self.assertIsNone(error)
        self.assertEqual(int(out.loc[0, "開示件数"]), 1)
        self.assertTrue(out.loc[0, "開示タイトル1"].startswith("🟨 "))

    def test_redirect_and_official_pdf_are_deduped_for_alphanumeric_code(self):
        official = document("446A0", "140120261026446001")
        redirected = dict(official, document_url=f'https://webapi.yanoshin.jp/rd.php?{official["document_url"]}')
        self.today_items = [redirected]
        self.pages[TODAY] = [[official]]

        out, error = self.attach(codes=("446a",))

        self.assertIsNone(error)
        self.assertEqual(out.loc[0, "code"], "446A")
        self.assertEqual(int(out.loc[0, "開示件数"]), 1)

    def test_partial_official_failure_keeps_rows_warns_and_retries_without_cached_failure(self):
        self.pages[TODAY] = [
            [document("79700", "first-page")],
            [document("79700", "second-page")],
        ]
        failed_url = f"{BASE_URL}I_list_002_20261026.html"
        self.fail_page_urls.add(failed_url)

        partial, partial_error = self.attach()

        self.assertEqual(int(partial.loc[0, "開示件数"]), 1)
        self.assertIsNotNone(partial_error)
        self.assertTrue(partial_error.startswith("partial:"), partial_error)
        self.assertTrue(partial.attrs["tdnet_official_diag"]["errors"])
        first_attempt_count = self.requested.count(failed_url)
        self.fail_page_urls.clear()

        complete, _complete_error = self.attach()

        self.assertEqual(int(complete.loc[0, "開示件数"]), 2)
        self.assertFalse(complete.attrs["tdnet_official_diag"]["errors"])
        self.assertGreater(self.requested.count(failed_url), first_attempt_count)

    def test_official_failure_with_yanoshin_rows_is_reported_as_partial(self):
        self.today_items = [document("79700", "unverified")]
        self.fail_page_urls.add(self.ns["TDNET_OFFICIAL_MAIN_URL"])

        out, error = self.attach()

        self.assertEqual(int(out.loc[0, "開示件数"]), 1)
        self.assertIsNotNone(error)
        self.assertTrue(error.startswith("partial:"), error)
        self.assertTrue(out.attrs["tdnet_official_diag"]["errors"])

    def test_default_page_budget_reaches_sixth_page(self):
        self.pages[TODAY] = [[document("79700", f"page-{page}")] for page in range(1, 7)]

        out, _error = self.attach()

        self.assertEqual(int(out.loc[0, "開示件数"]), 6)
        self.assertIn(f"{BASE_URL}I_list_006_20261026.html", self.requested)
        self.assertFalse(out.attrs["tdnet_official_diag"]["errors"])

    def test_page_budget_exhaustion_reports_incomplete_result(self):
        self.pages[TODAY] = [[document("79700", "first-page")], [document("79700", "second-page")]]

        with patch.object(self.ns["requests"], "get", side_effect=self.response):
            out, diag = self.ns["_fetch_tdnet_official_for_dates_uncached"]({TODAY}, max_pages=1)

        self.assertEqual(len(out), 1)
        self.assertTrue(diag["errors"])
        self.assertNotIn(f"{BASE_URL}I_list_002_20261026.html", self.requested)

    def test_successful_official_result_is_reused_within_cache_period(self):
        self.pages[TODAY] = [[document("79700", "cached-success")]]
        first, _ = self.attach()
        main_count = self.requested.count(self.ns["TDNET_OFFICIAL_MAIN_URL"])
        second, _ = self.attach()

        self.assertEqual(int(first.loc[0, "開示件数"]), 1)
        self.assertEqual(int(second.loc[0, "開示件数"]), 1)
        self.assertEqual(self.requested.count(self.ns["TDNET_OFFICIAL_MAIN_URL"]), main_count)


if __name__ == "__main__":
    unittest.main()
