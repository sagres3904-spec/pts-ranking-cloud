import time

_script_started_at = time.perf_counter()

import streamlit as st

APP_BUILD_ID = "startup-lightweight-20261209"

# Render the existing controls before loading data-processing dependencies.
# Streamlit runs this script as __main__; helper-only tests can still load
# the definitions below without rendering widgets.
_fetch_requested = False
if __name__ == "__main__":
    st.set_page_config(layout="wide")
    st.title("PTSナイトタイム上昇率ランキング + TDnet適時開示")

    debug = st.checkbox("診断表示（開発用）", value=False)
    st.caption("🟦＝新しい対象日　🟨＝古い対象日（日本時間）。土日は金曜・木曜、月曜は月曜・前週金曜。公式TDnetで確認し、最大5分間は取得済みの情報を使います。")
    if debug:
        st.caption(f"Build: {APP_BUILD_ID}")
        st.caption("診断メモ: 価格ベースのS高判定は通常制限値幅ベースです（臨時の制限値幅拡大は未対応）。")

    pct_min = st.text_input("上昇率(%)の下限", value="5")
    vol_min = st.text_input("出来高の下限", value="1000")
    ignore_volume_for_stop_high = st.checkbox("ストップ高は出来高条件を無視", value=True)
    max_pages = st.text_input("最大ページ数（安全のため）", value="30")
    _fetch_requested = st.button("取得して表示")
    if debug:
        st.caption(f"画面準備（スクリプト内）: {time.perf_counter() - _script_started_at:.3f} 秒")
    if not _fetch_requested:
        st.info("条件を設定して「取得して表示」を押してください。")
        st.stop()


# Data imports and helper definitions are only needed on a fetch run.
import re
import datetime
from typing import Optional, Tuple
from urllib.parse import urljoin, urlsplit, urlunsplit, unquote
from zoneinfo import ZoneInfo

import pandas as pd
import requests
from bs4 import BeautifulSoup


SBI_STOCK_DETAIL_URL_BASE = (
    "https://www.sbisec.co.jp/ETGate/WPLETsiR001Control/"
    "WPLETsiR001Ilst10/getDetailOfStockPriceJP"
)


# ========= ユーティリティ =========

def _safe_text(x) -> str:
    if x is None:
        return ""
    try:
        if pd.isna(x):
            return ""
    except Exception:
        pass
    s = str(x).strip()
    if s.lower() == "nan":
        return ""
    return s


def _make_sbi_stock_url(code: str) -> str:
    stock_code = _safe_text(code).upper()
    if stock_code == "":
        return ""
    return (
        f"{SBI_STOCK_DETAIL_URL_BASE}"
        f"?OutSide=on&exchange_code=JPN&getFlg=on&stock_sec_code_mul={stock_code}"
    )


def _make_sbi_stock_link_value(code: str, display_text: str) -> str:
    url = _make_sbi_stock_url(code)
    if url == "":
        return ""

    label = _safe_text(display_text)
    if label == "":
        label = _safe_text(code).upper()
    if label == "":
        return url
    return f"{url}#sbi_display_name={label}"


def _add_sbi_stock_links_for_display(df_in: pd.DataFrame) -> pd.DataFrame:
    df_out = df_in.copy()
    if "code" not in df_out.columns or "name" not in df_out.columns:
        return df_out

    df_out["name"] = df_out.apply(
        lambda row: _make_sbi_stock_link_value(row.get("code", ""), row.get("name", "")),
        axis=1,
    )
    return df_out


def _to_int(text: str) -> Optional[int]:
    if text is None:
        return None
    t = str(text).strip()
    if t == "":
        return None
    t = t.replace(",", "")
    digits = "".join([c for c in t if c.isdigit()])
    return int(digits) if digits != "" else None


def _to_float_pct(pct_text: str) -> Optional[float]:
    if pct_text is None:
        return None
    s = str(pct_text).replace("％", "%")
    m = re.findall(r"[-+]?\d+(?:\.\d+)?\s*%", s)
    if len(m) > 0:
        x = m[0].replace("%", "").strip()
        try:
            return float(x)
        except Exception:
            return None
    m2 = re.findall(r"[-+]?\d+(?:\.\d+)?", s)
    if len(m2) > 0:
        try:
            return float(m2[0])
        except Exception:
            return None
    return None


def _to_float_number(text: str) -> Optional[float]:
    if text is None:
        return None
    s = _safe_text(text).replace(",", "")
    if s == "":
        return None
    m = re.findall(r"[-+]?\d+(?:\.\d+)?", s)
    if len(m) == 0:
        return None
    try:
        return float(m[0])
    except Exception:
        return None


# ========= Yanoshin TDnet =========

def _normalize_company_code(s) -> str:
    s = _safe_text(s).upper()
    if s == "":
        return ""

    # 英字入りコードは 446A / 446A0 を 446A に正規化
    if re.search(r"[A-Za-z]", s):
        alnum = re.sub(r"[^A-Z0-9]", "", s)
        if re.fullmatch(r"\d{3}[A-Z]0", alnum):
            return alnum[:4]
        if re.fullmatch(r"\d{3}[A-Z]", alnum):
            return alnum
        return alnum

    # 数値コードは「5桁末尾0を落とす」→「4桁は4桁で維持」に統一
    digits = re.sub(r"\D", "", s)
    if digits == "":
        return ""
    if len(digits) == 5 and digits.endswith("0"):
        return digits[:4]
    if len(digits) == 4:
        return digits
    if len(digits) < 4:
        return digits.zfill(4)
    return digits[:4]


def _extract_date_from_pubdate(pubdate: str) -> Optional[datetime.date]:
    s = _safe_text(pubdate)
    if s == "":
        return None

    m = re.search(r"(\d{4})[-/](\d{2})[-/](\d{2})", s)
    if m:
        try:
            return datetime.date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except Exception:
            return None

    m2 = re.search(r"(\d{4})(\d{2})(\d{2})", s)
    if m2:
        try:
            return datetime.date(int(m2.group(1)), int(m2.group(2)), int(m2.group(3)))
        except Exception:
            return None

    return None


def _determine_disclosure_target_dates(
    td_today: pd.DataFrame,
    td_yesterday: pd.DataFrame,
    jst_today: Optional[datetime.date] = None,
) -> set:
    # Only weekdays are considered. Do not derive target dates from provider
    # data: even an HTTP 200 response can contain stale disclosures.
    # Sat/Sun => Fri + Thu; Mon => Mon + the previous Fri.
    if jst_today is None:
        jst_today = datetime.datetime.now(ZoneInfo("Asia/Tokyo")).date()
    target_dates = set()
    day = jst_today
    while len(target_dates) < 2:
        if day.weekday() < 5:  # Monday=0, Friday=4
            target_dates.add(day)
        day -= datetime.timedelta(days=1)
    return target_dates


def _filter_code_backfill_to_target_dates(
    code_backfill_df: pd.DataFrame,
    target_dates,
) -> pd.DataFrame:
    filtered_df = code_backfill_df.copy()
    if len(filtered_df) == 0:
        filtered_df["pub_date_only"] = pd.Series(dtype=object)
        return filtered_df

    filtered_df["pub_date_only"] = filtered_df["pubdate"].apply(_extract_date_from_pubdate)
    return filtered_df[filtered_df["pub_date_only"].apply(lambda d: d in target_dates)].copy()


TDNET_OFFICIAL_MAIN_URL = "https://www.release.tdnet.info/inbs/I_main_00.html"
TDNET_OFFICIAL_USER_AGENT = "pts-ranking-cloud/official-tdnet-fallback"
TDNET_OFFICIAL_MAX_PAGES = 50
TDNET_OFFICIAL_COLUMNS = ["code", "source_tag", "title", "document_url", "pubdate"]


class _TdnetOfficialFetchError(Exception):
    def __init__(self, diag: dict, df: Optional[pd.DataFrame] = None):
        super().__init__("tdnet official fetch failed")
        self.diag = diag
        self.df = df


def _empty_tdnet_official_df() -> pd.DataFrame:
    return pd.DataFrame(columns=TDNET_OFFICIAL_COLUMNS)


def _empty_tdnet_official_diag() -> dict:
    return {
        "attempt_dates": [],
        "attempt_urls": [],
        "page_status_codes": [],
        "page_raw_rows": [],
        "normalized_count": 0,
        "dropped_rows": 0,
        "errors": [],
    }


def _make_tdnet_official_pubdate(selected_date: datetime.date, time_text: str) -> str:
    t = _safe_text(time_text)
    if re.fullmatch(r"\d{1,2}:\d{2}", t):
        hh, mm = t.split(":", 1)
        return f"{selected_date.isoformat()} {int(hh):02d}:{mm}:00"
    return selected_date.isoformat()


def _parse_tdnet_official_day_options(main_html: str, base_url: str = TDNET_OFFICIAL_MAIN_URL) -> dict:
    soup = BeautifulSoup(main_html or "", "html.parser")
    selector = soup.find("select", {"name": "daylist"}) or soup.find("select", {"id": "day-selector"})
    if selector is None:
        raise RuntimeError("tdnet official provider parse error: day selector not found")

    options = {}
    for opt in selector.find_all("option"):
        value = _safe_text(opt.get("value"))
        m = re.search(r"I_list_001_(\d{8})\.html$", value)
        if not m:
            continue
        try:
            d = datetime.datetime.strptime(m.group(1), "%Y%m%d").date()
        except Exception:
            continue
        options[d] = urljoin(base_url, value)
    return options


def _tdnet_official_same_date_links(soup: BeautifulSoup, selected_date: datetime.date, current_url: str) -> list:
    ymd = selected_date.strftime("%Y%m%d")
    links = []
    for tag in soup.find_all(attrs={"onclick": True}):
        onclick = _safe_text(tag.get("onclick"))
        for page, date_text in re.findall(r"I_list_(\d{3})_(\d{8})\.html", onclick):
            if date_text == ymd:
                links.append(urljoin(current_url, f"I_list_{page}_{date_text}.html"))
    return links


def _parse_tdnet_official_page(
    html: str,
    selected_date: datetime.date,
    page_url: str,
) -> Tuple[pd.DataFrame, dict]:
    diag = {"raw_rows": 0, "dropped_rows": 0, "next_urls": []}
    soup = BeautifulSoup(html or "", "html.parser")

    table = soup.find(id="main-list-table")
    info_box = soup.find(id="kaiji-info-box-top")
    info_text = info_box.get_text(" ", strip=True) if info_box is not None else ""

    if table is None:
        if "開示された情報はありません" in info_text:
            return _empty_tdnet_official_df(), diag
        raise RuntimeError("tdnet official provider parse error: main-list-table not found")

    diag["next_urls"] = _tdnet_official_same_date_links(soup, selected_date, page_url)

    rows = []
    for tr in table.find_all("tr"):
        cells = tr.find_all("td")
        if len(cells) < 4:
            diag["dropped_rows"] += 1
            continue

        diag["raw_rows"] += 1
        time_text = cells[0].get_text(" ", strip=True)
        code = _normalize_company_code(cells[1].get_text(" ", strip=True))
        company_name = cells[2].get_text(" ", strip=True)

        pdf_link = None
        for a in tr.find_all("a", href=True):
            href = _safe_text(a.get("href"))
            if href.lower().endswith(".pdf"):
                pdf_link = a
                break

        title = ""
        pdf_url = ""
        if pdf_link is not None:
            title = pdf_link.get_text(" ", strip=True)
            pdf_url = urljoin(page_url, _safe_text(pdf_link.get("href")))

        if code == "" or title == "" or pdf_url == "":
            diag["dropped_rows"] += 1
            continue

        rows.append(
            {
                "code": code,
                "source_tag": f"tdnet_official_{selected_date.strftime('%Y%m%d')}",
                "title": title,
                "document_url": pdf_url,
                "pubdate": _make_tdnet_official_pubdate(selected_date, time_text),
                "company_name": company_name,
            }
        )

    if len(rows) == 0:
        return _empty_tdnet_official_df(), diag
    return pd.DataFrame(rows).reindex(columns=TDNET_OFFICIAL_COLUMNS + ["company_name"]), diag


def _fetch_tdnet_official_page(url: str, timeout=(5, 15), max_retries: int = 1) -> Tuple[str, int]:
    headers = {"User-Agent": TDNET_OFFICIAL_USER_AGENT}
    last_exc = None
    for attempt in range(max_retries + 1):
        try:
            response = requests.get(url, headers=headers, timeout=timeout)
            status_code = int(getattr(response, "status_code", 0) or 0)
            if status_code in [429] or 500 <= status_code <= 599:
                if attempt < max_retries:
                    continue
            response.raise_for_status()
            apparent = getattr(response, "apparent_encoding", None)
            if apparent:
                response.encoding = apparent
            text = getattr(response, "text", "")
            return text, status_code
        except requests.exceptions.RequestException as exc:
            last_exc = exc
            if attempt >= max_retries:
                raise
    if last_exc is not None:
        raise last_exc
    raise RuntimeError("tdnet official provider fetch failed")


def _fetch_tdnet_official_for_dates_uncached(
    target_dates,
    max_pages: int = TDNET_OFFICIAL_MAX_PAGES,
) -> Tuple[pd.DataFrame, dict]:
    diag = _empty_tdnet_official_diag()
    target_date_list = sorted(set(target_dates), reverse=True)
    diag["attempt_dates"] = [str(d) for d in target_date_list]

    try:
        diag["attempt_urls"].append(TDNET_OFFICIAL_MAIN_URL)
        main_html, main_status = _fetch_tdnet_official_page(TDNET_OFFICIAL_MAIN_URL)
        diag["page_status_codes"].append({"url": TDNET_OFFICIAL_MAIN_URL, "status_code": main_status})
        date_urls = _parse_tdnet_official_day_options(main_html, TDNET_OFFICIAL_MAIN_URL)
    except Exception as exc:
        diag["errors"].append(_short_yanoshin_error_message(exc))
        return _empty_tdnet_official_df(), diag

    parts = []
    for selected_date in target_date_list:
        first_url = date_urls.get(selected_date)
        if first_url is None:
            diag["errors"].append(f"date not listed: {selected_date}")
            continue

        queue = [first_url]
        seen = set()
        while len(queue) > 0 and len(seen) < max_pages:
            page_url = queue.pop(0)
            if page_url in seen:
                continue
            seen.add(page_url)
            diag["attempt_urls"].append(page_url)

            try:
                html, status_code = _fetch_tdnet_official_page(page_url)
                diag["page_status_codes"].append({"url": page_url, "status_code": status_code})
                page_df, page_diag = _parse_tdnet_official_page(html, selected_date, page_url)
            except Exception as exc:
                diag["errors"].append(_short_yanoshin_error_message(exc))
                continue

            diag["page_raw_rows"].append({"url": page_url, "raw_rows": int(page_diag.get("raw_rows", 0))})
            diag["dropped_rows"] += int(page_diag.get("dropped_rows", 0))
            if len(page_df) > 0:
                parts.append(page_df.reindex(columns=TDNET_OFFICIAL_COLUMNS))

            for next_url in page_diag.get("next_urls", []):
                if next_url not in seen and next_url not in queue:
                    queue.append(next_url)

        if any(url not in seen for url in queue):
            diag["errors"].append(f"page limit reached: {selected_date} ({max_pages} pages)")

    if len(parts) > 0:
        out = pd.concat(parts, ignore_index=True).reindex(columns=TDNET_OFFICIAL_COLUMNS)
    else:
        out = _empty_tdnet_official_df()
    diag["normalized_count"] = int(len(out))
    return out, diag


@st.cache_data(ttl=300, show_spinner=False)
def _fetch_tdnet_official_for_dates_cached(target_dates_tuple, max_pages: int = TDNET_OFFICIAL_MAX_PAGES):
    df, diag = _fetch_tdnet_official_for_dates_uncached(target_dates_tuple, max_pages=max_pages)
    if len(diag.get("errors", [])) > 0:
        # Preserve usable rows, but do not cache a failed/partial fetch for five minutes.
        raise _TdnetOfficialFetchError(diag, df)
    return df, diag


def _fetch_tdnet_official_for_dates(
    target_dates,
    max_pages: int = TDNET_OFFICIAL_MAX_PAGES,
    use_cache: bool = True,
) -> Tuple[pd.DataFrame, dict]:
    target_dates_tuple = tuple(sorted(set(target_dates), reverse=True))
    if use_cache:
        try:
            return _fetch_tdnet_official_for_dates_cached(target_dates_tuple, max_pages=max_pages)
        except _TdnetOfficialFetchError as exc:
            return exc.df if exc.df is not None else _empty_tdnet_official_df(), exc.diag
    return _fetch_tdnet_official_for_dates_uncached(target_dates_tuple, max_pages=max_pages)


def attach_disclosures(
    df_in: pd.DataFrame,
    debug: bool = False,
    *,
    jst_today: Optional[datetime.date] = None,
) -> pd.DataFrame:
    url_today = "https://webapi.yanoshin.jp/webapi/tdnet/list/today.json2?limit=2000"
    url_yesterday = "https://webapi.yanoshin.jp/webapi/tdnet/list/yesterday.json2?limit=2000"
    code_specific_chunk_size = 40
    code_specific_limit = 300

    def _unwrap_yanoshin_document_redirect(raw_url) -> str:
        s = _safe_text(raw_url)
        if s == "":
            return ""

        try:
            parts = urlsplit(s)
        except Exception:
            return s

        if parts.netloc.lower() != "webapi.yanoshin.jp" or parts.path.rstrip("/").lower() != "/rd.php":
            return s

        redirect_query = unquote(parts.query).strip()
        candidates = [redirect_query]
        candidates.extend(
            part.split("=", 1)[1]
            for part in redirect_query.split("&")
            if "=" in part
        )
        for candidate in candidates:
            target = unquote(candidate).strip()
            if re.match(r"^https?://", target, flags=re.IGNORECASE):
                return target
        return s

    def _canonicalize_document_url(raw_url) -> str:
        s = _unwrap_yanoshin_document_redirect(raw_url)
        if s == "":
            return ""

        try:
            parts = urlsplit(s)
        except Exception:
            return s.rstrip("/")

        scheme = parts.scheme.lower()
        netloc = parts.netloc.lower()
        path = parts.path.rstrip("/")
        if path == "" and parts.path.startswith("/"):
            path = "/"
        return urlunsplit((scheme, netloc, path, "", ""))

    def _extract_doc_identity(raw_url) -> str:
        canonical_url = _canonicalize_document_url(raw_url)
        if canonical_url == "":
            return ""

        try:
            path = urlsplit(canonical_url).path
        except Exception:
            path = ""

        normalized_path = unquote(path).rstrip("/")
        if normalized_path != "":
            return normalized_path
        return canonical_url

    def _pick_value(it: dict, *keys) -> str:
        if not isinstance(it, dict):
            return ""

        for k in keys:
            v = it.get(k)
            if v is not None and _safe_text(v) != "":
                return v

        normalized = {}
        for k, v in it.items():
            nk = re.sub(r"[^a-z0-9]", "", str(k).lower())
            normalized[nk] = v

        for k in keys:
            nk = re.sub(r"[^a-z0-9]", "", str(k).lower())
            if nk in normalized and _safe_text(normalized[nk]) != "":
                return normalized[nk]
        return ""

    def _normalize_code_value(raw_code) -> str:
        if raw_code is None:
            return ""
        try:
            if isinstance(raw_code, float) and pd.isna(raw_code):
                return ""
            if isinstance(raw_code, (int, float)):
                return _normalize_company_code(str(int(float(raw_code))))
        except Exception:
            pass

        s = _safe_text(raw_code)
        if s == "":
            return ""
        try:
            f = float(s)
            if pd.notna(f):
                return _normalize_company_code(str(int(f)))
        except Exception:
            pass
        return _normalize_company_code(s)

    def _normalize_yanoshin_df(raw_df: pd.DataFrame, source_tag: str) -> pd.DataFrame:
        expanded_df = raw_df.copy()
        if "Tdnet" in expanded_df.columns:
            tdnet_rows = []
            for _, row in expanded_df.iterrows():
                tdnet_val = row.get("Tdnet")
                if isinstance(tdnet_val, dict):
                    tdnet_rows.append(tdnet_val)
                else:
                    tdnet_rows.append({})
            expanded_df = pd.json_normalize(tdnet_rows)

        rows = []
        for _, row in expanded_df.iterrows():
            it = row.to_dict() if hasattr(row, "to_dict") else dict(row)
            raw_code = _pick_value(it, "company_code", "code", "CompanyCode", "Company_Code")
            raw_title = _pick_value(it, "title", "Title", "subject", "Subject")
            raw_url = _pick_value(it, "document_url", "documentUrl", "pdf_url", "pdfUrl", "url", "Url")
            raw_pubdate = _pick_value(it, "pubdate", "Pubdate", "date", "Date", "published_at")

            rows.append(
                {
                    "code": _normalize_code_value(raw_code),
                    "source_tag": source_tag,
                    "title": _safe_text(raw_title),
                    "document_url": _safe_text(raw_url),
                    "pubdate": _safe_text(raw_pubdate),
                }
            )

        if len(rows) == 0:
            return pd.DataFrame(columns=["code", "source_tag", "title", "document_url", "pubdate"])
        return pd.DataFrame(rows)

    def _yanoshin_items_from_json(data) -> list:
        if isinstance(data, list):
            items = data
        elif isinstance(data, dict):
            items = data.get("items")
            if items is None:
                items = data.get("result")
            if items is None:
                items = data.get("Tdnet")
            if items is None:
                raise ValueError("json schema mismatch")
        else:
            raise ValueError("json schema mismatch")

        if not isinstance(items, list):
            raise ValueError("json schema mismatch")

        flat_items = []
        for item in items:
            if isinstance(item, dict) and isinstance(item.get("Tdnet"), dict):
                flat_items.append(item.get("Tdnet"))
            else:
                flat_items.append(item)
        return flat_items

    def _fetch_yanoshin_disclosures(url: str, source_tag: str) -> Tuple[pd.DataFrame, Optional[int], pd.DataFrame, Optional[str]]:
        try:
            r = requests.get(url, timeout=20)
            r.raise_for_status()
            data = r.json()
        except requests.exceptions.RequestException as exc:
            return _normalize_yanoshin_df(pd.DataFrame(), source_tag=source_tag), None, pd.DataFrame(), _short_yanoshin_error_message(exc)
        except ValueError:
            return _normalize_yanoshin_df(pd.DataFrame(), source_tag=source_tag), None, pd.DataFrame(), "json decode error"

        try:
            items = _yanoshin_items_from_json(data)
        except ValueError:
            return _normalize_yanoshin_df(pd.DataFrame(), source_tag=source_tag), int(r.status_code), pd.DataFrame(), "json schema mismatch"
        raw_df = pd.DataFrame(items)
        normalized_df = _normalize_yanoshin_df(raw_df, source_tag=source_tag)
        return normalized_df, int(r.status_code), raw_df, None

    td_today, status_today, raw_today, error_today = _fetch_yanoshin_disclosures(url_today, source_tag="yanoshin_today")
    td_yesterday, status_yesterday, raw_yesterday, error_yesterday = _fetch_yanoshin_disclosures(
        url_yesterday,
        source_tag="yanoshin_yesterday",
    )
    fetch_errors = [err for err in [error_today, error_yesterday] if err is not None]
    target_dates = _determine_disclosure_target_dates(td_today, td_yesterday, jst_today=jst_today)
    td_today = _filter_code_backfill_to_target_dates(td_today, target_dates)
    td_yesterday = _filter_code_backfill_to_target_dates(td_yesterday, target_dates)

    candidate_codes = []
    if "code" in df_in.columns:
        seen_codes = set()
        for raw_code in df_in["code"].tolist():
            code = _normalize_company_code(raw_code)
            if code != "" and code not in seen_codes:
                seen_codes.add(code)
                candidate_codes.append(code)

    def _chunks(values: list, size: int):
        for i in range(0, len(values), size):
            yield values[i : i + size]

    code_specific_parts = []
    code_specific_urls = []
    code_specific_errors = []
    code_specific_raw_count = 0
    for chunk in _chunks(candidate_codes, code_specific_chunk_size):
        codes_part = "-".join(chunk)
        url = f"https://webapi.yanoshin.jp/webapi/tdnet/list/{codes_part}.json2?limit={code_specific_limit}"
        code_specific_urls.append(url)
        try:
            td_code_part, _status_code, raw_code_part, error_code = _fetch_yanoshin_disclosures(
                url,
                source_tag="yanoshin_code_backfill",
            )
        except Exception as exc:
            td_code_part = _normalize_yanoshin_df(pd.DataFrame(), source_tag="yanoshin_code_backfill")
            raw_code_part = pd.DataFrame()
            error_code = _short_yanoshin_error_message(exc)

        code_specific_raw_count += int(len(raw_code_part))
        if error_code is not None:
            code_specific_errors.append(error_code)
        if len(td_code_part) > 0:
            code_specific_parts.append(td_code_part)

    if len(code_specific_parts) > 0:
        td_code_specific_unfiltered = pd.concat(code_specific_parts, ignore_index=True)
    else:
        td_code_specific_unfiltered = _normalize_yanoshin_df(pd.DataFrame(), source_tag="yanoshin_code_backfill")

    if len(td_code_specific_unfiltered) > 0:
        td_code_specific_with_dates = td_code_specific_unfiltered.copy()
        td_code_specific_with_dates["pub_date_only"] = td_code_specific_with_dates["pubdate"].apply(_extract_date_from_pubdate)
    else:
        td_code_specific_with_dates = td_code_specific_unfiltered.copy()
        td_code_specific_with_dates["pub_date_only"] = pd.Series(dtype=object)

    code_specific_date_parseable_count = int(
        td_code_specific_with_dates["pub_date_only"].apply(lambda d: isinstance(d, datetime.date)).sum()
    )
    td_code_specific = _filter_code_backfill_to_target_dates(td_code_specific_unfiltered, target_dates)
    code_specific_in_target_date_count = int(len(td_code_specific))
    code_specific_out_of_target_date_count = int(
        code_specific_date_parseable_count - code_specific_in_target_date_count
    )
    code_specific_unparseable_date_count = int(
        len(td_code_specific_unfiltered) - code_specific_date_parseable_count
    )
    yanoshin_parts = [td_today, td_yesterday, td_code_specific]
    td_yanoshin_combined = pd.concat(yanoshin_parts, ignore_index=True)
    if len(td_yanoshin_combined) > 0:
        td_yanoshin_valid = td_yanoshin_combined.copy()
        td_yanoshin_valid["code"] = td_yanoshin_valid["code"].apply(_normalize_company_code)
        td_yanoshin_valid["document_url"] = td_yanoshin_valid["document_url"].apply(_safe_text)
        yanoshin_valid_count = int(
            ((td_yanoshin_valid["code"] != "") & (td_yanoshin_valid["document_url"] != "")).sum()
        )
    else:
        yanoshin_valid_count = 0

    fallback_reasons = []
    if len(fetch_errors) > 0:
        fallback_reasons.extend(fetch_errors)
    if len(code_specific_errors) > 0:
        fallback_reasons.extend([f"code backfill: {err}" for err in code_specific_errors])
    if yanoshin_valid_count == 0:
        fallback_reasons.append("yanoshin valid disclosure count is zero")

    # HTTP 200 and nonzero rows do not establish completeness. Yanoshin can miss
    # entire time ranges while these checks pass, so always verify with TDnet.
    tdnet_official, tdnet_official_diag = _fetch_tdnet_official_for_dates(target_dates)

    td = pd.concat([td_today, td_yesterday, td_code_specific, tdnet_official], ignore_index=True)

    if len(td) > 0:
        td["code"] = td["code"].apply(_normalize_company_code)
        td["document_url"] = td["document_url"].apply(_safe_text)
        td["title"] = td["title"].apply(_safe_text)
        td["pubdate"] = td["pubdate"].apply(_safe_text)

        required_cols = ["code", "document_url"]
        missing_cols = [c for c in required_cols if c not in td.columns]
        if len(missing_cols) > 0:
            if debug:
                st.write("【診断】空フィルタ前の不足列:", missing_cols)
                st.write("【診断】空フィルタ前のcolumns:", td.columns.tolist())
                st.write("【診断】空フィルタ前のhead(3):")
                st.dataframe(td.head(3))
            st.error(f"Yanoshinデータの必須列が不足しています: {missing_cols}")
            raise RuntimeError(f"Yanoshin required columns missing: {missing_cols}")

        if len(td_code_specific) > 0:
            td_code_specific_for_debug = td_code_specific.copy()
            td_code_specific_for_debug["code"] = td_code_specific_for_debug["code"].apply(_normalize_company_code)
            td_code_specific_for_debug["document_url"] = td_code_specific_for_debug["document_url"].apply(_safe_text)
        else:
            td_code_specific_for_debug = pd.DataFrame(columns=["code", "document_url"])

        before_filter = len(td)
        td = td[(td["code"] != "") & (td["document_url"] != "")].copy()
        after_filter = len(td)
        dropped_by_empty_filter = before_filter - after_filter
        td["canonical_url"] = td["document_url"].apply(_canonicalize_document_url)
        td["doc_identity"] = td["document_url"].apply(_extract_doc_identity)
        td["pub_date_only"] = td["pubdate"].apply(_extract_date_from_pubdate)

        td = td.drop_duplicates(subset=["code", "doc_identity"], keep="first")
    else:
        td = pd.DataFrame(
            columns=["code", "title", "document_url", "canonical_url", "doc_identity", "pubdate", "pub_date_only"]
        )
        dropped_by_empty_filter = 0
        td_code_specific_for_debug = pd.DataFrame(columns=["code", "document_url"])

    tdnet_official_count = int(len(tdnet_official))
    if yanoshin_valid_count > 0 and tdnet_official_count > 0:
        disclosure_provider = "mixed"
    elif tdnet_official_count > 0:
        disclosure_provider = "tdnet_official"
    elif yanoshin_valid_count > 0:
        disclosure_provider = "yanoshin"
    else:
        disclosure_provider = "none"

    # Label the newer/older selected weekdays, even across weekends.
    max_date = max(target_dates)
    prev_date = min(target_dates)

    def _day_tag(d: Optional[datetime.date]) -> str:
        if d is None:
            return ""
        if max_date is not None and d == max_date:
            return "当日"
        if prev_date is not None and d == prev_date:
            return "前日"
        return ""

    if len(td) > 0:
        td["day_tag"] = td["pub_date_only"].apply(_day_tag)
    else:
        td["day_tag"] = ""

    today_code_samples = []
    today_url_samples = []
    if len(raw_today) > 0:
        for _, r in raw_today.head(10).iterrows():
            it = r.to_dict()
            raw_code = _pick_value(it, "company_code", "code", "CompanyCode", "Company_Code")
            today_code_samples.append(_normalize_code_value(raw_code))
        for _, r in raw_today.head(3).iterrows():
            it = r.to_dict()
            today_url_samples.append(_pick_value(it, "document_url", "documentUrl", "pdf_url", "pdfUrl", "url", "Url"))

    empty_url_count = 0
    if len(td_today) > 0:
        empty_url_count = int((td_today["document_url"] == "").sum())

    pubdate_samples = []
    uniq_dates_text = []
    if len(td) > 0:
        pubdate_samples = td["pubdate"].dropna().head(10).tolist()
        uniq_dates = sorted(
            set([d for d in td["pub_date_only"].tolist() if isinstance(d, datetime.date)]),
            reverse=True,
        )
        uniq_dates_text = [str(x) for x in uniq_dates]

    def _rank(tag: str) -> int:
        if tag == "当日":
            return 0
        if tag == "前日":
            return 1
        return 9

    def _decorate_title(day_tag: str, title: str) -> str:
        title = _safe_text(title)
        if day_tag == "当日":
            prefix = "🟦 "
        elif day_tag == "前日":
            prefix = "🟨 "
        else:
            prefix = ""
        if title == "":
            return prefix + "(タイトルなし)"
        return prefix + title

    by_code = {}
    if len(td) > 0:
        td2 = td.copy()
        td2["rank"] = td2["day_tag"].apply(_rank)
        td2 = td2.sort_values(by=["code", "rank"], ascending=True)

        for _, row in td2.iterrows():
            c = _normalize_company_code(row.get("code", ""))
            day_tag = _safe_text(row.get("day_tag", ""))
            title_text = _decorate_title(day_tag, row.get("title", ""))
            url = _safe_text(row.get("document_url", ""))
            pubdate = _safe_text(row.get("pubdate", ""))
            by_code.setdefault(c, []).append((day_tag, title_text, url, pubdate))

    df_out = df_in.copy()
    df_out["code"] = df_out["code"].apply(_normalize_company_code)

    df_out["開示件数"] = df_out["code"].apply(lambda c: len(by_code.get(c, [])))

    def _get_item(c, i):
        items = by_code.get(c, [])
        if i < len(items):
            _dt, title_text, url, _pubdate = items[i]
            return title_text, url
        return "", ""

    for i in range(3):
        df_out[f"開示タイトル{i+1}"] = df_out["code"].apply(lambda c, i=i: _get_item(c, i)[0])
        df_out[f"PDFリンク{i+1}"] = df_out["code"].apply(lambda c, i=i: _get_item(c, i)[1])

    def _top5(c):
        items = by_code.get(c, [])[:5]
        return [{"title": t, "url": u} for (_dt, t, u, _pubdate) in items]

    df_out["_開示上位5"] = df_out["code"].apply(_top5)

    pdf_cols = [f"PDFリンク{i+1}" for i in range(3)]
    attached_url_rows = int(df_out[pdf_cols].apply(lambda row: any(_safe_text(v) != "" for v in row), axis=1).sum())
    signpost_in_candidates = "3996" in set(candidate_codes)
    signpost_items = by_code.get("3996", [])
    signpost_pdf_links = [signpost_items[i][2] if i < len(signpost_items) else "" for i in range(3)]
    signpost_code_specific_count = 0
    if len(td_code_specific_for_debug) > 0:
        signpost_code_specific_count = int(
            (
                (td_code_specific_for_debug["code"] == "3996")
                & (td_code_specific_for_debug["document_url"].apply(_safe_text) != "")
            ).sum()
        )
    birdman_in_candidates = "7063" in set(candidate_codes)
    birdman_items = by_code.get("7063", [])
    birdman_pdf_links = [birdman_items[i][2] if i < len(birdman_items) else "" for i in range(3)]
    birdman_attached_pubdates = [item[3] for item in birdman_items]
    birdman_code_specific_raw_count = 0
    birdman_code_specific_filtered_count = 0
    if len(td_code_specific_unfiltered) > 0:
        birdman_raw_df = td_code_specific_unfiltered.copy()
        birdman_raw_df["code"] = birdman_raw_df["code"].apply(_normalize_company_code)
        birdman_code_specific_raw_count = int((birdman_raw_df["code"] == "7063").sum())
    if len(td_code_specific) > 0:
        birdman_filtered_df = td_code_specific.copy()
        birdman_filtered_df["code"] = birdman_filtered_df["code"].apply(_normalize_company_code)
        birdman_code_specific_filtered_count = int((birdman_filtered_df["code"] == "7063").sum())
    df_out.attrs["yanoshin_fetch_success_count"] = int(2 - len(fetch_errors))
    df_out.attrs["yanoshin_fetch_failed_count"] = int(len(fetch_errors))
    df_out.attrs["yanoshin_fetch_errors"] = fetch_errors
    df_out.attrs["yanoshin_fetched_disclosure_count"] = int(len(td_today) + len(td_yesterday) + len(td_code_specific))
    df_out.attrs["yanoshin_attached_url_rows"] = attached_url_rows
    df_out.attrs["disclosure_provider"] = disclosure_provider
    df_out.attrs["disclosure_fallback_reasons"] = fallback_reasons
    df_out.attrs["tdnet_official_count"] = tdnet_official_count
    df_out.attrs["tdnet_official_diag"] = tdnet_official_diag
    df_out.attrs["yanoshin_debug_info"] = {
        "url_today": url_today,
        "url_yesterday": url_yesterday,
        "code_specific_urls": code_specific_urls,
        "disclosure_provider": disclosure_provider,
        "fallback_reasons": fallback_reasons,
        "status_today": status_today,
        "status_yesterday": status_yesterday,
        "success_count": int(2 - len(fetch_errors)),
        "failed_count": int(len(fetch_errors)),
        "fetch_errors": fetch_errors,
        "td_today_count": int(len(td_today)),
        "td_yesterday_count": int(len(td_yesterday)),
        "target_dates": [str(d) for d in sorted(target_dates, reverse=True)],
        "code_specific_attempt_url_count": int(len(code_specific_urls)),
        "code_specific_count": int(len(td_code_specific)),
        "code_specific_raw_count": int(code_specific_raw_count),
        "code_specific_normalized_raw_count": int(len(td_code_specific_unfiltered)),
        "code_specific_date_parseable_count": code_specific_date_parseable_count,
        "code_specific_in_target_date_count": code_specific_in_target_date_count,
        "code_specific_out_of_target_date_count": code_specific_out_of_target_date_count,
        "code_specific_unparseable_date_count": code_specific_unparseable_date_count,
        "code_specific_failed_count": int(len(code_specific_errors)),
        "code_specific_errors": code_specific_errors,
        "yanoshin_success_url_count": int(2 - len(fetch_errors) + len(code_specific_urls) - len(code_specific_errors)),
        "yanoshin_failed_url_count": int(len(fetch_errors) + len(code_specific_errors)),
        "yanoshin_valid_count": yanoshin_valid_count,
        "tdnet_official_attempt_dates": tdnet_official_diag.get("attempt_dates", []),
        "tdnet_official_attempt_urls": tdnet_official_diag.get("attempt_urls", []),
        "tdnet_official_status_codes": tdnet_official_diag.get("page_status_codes", []),
        "tdnet_official_raw_rows": tdnet_official_diag.get("page_raw_rows", []),
        "tdnet_official_normalized_count": tdnet_official_count,
        "tdnet_official_dropped_rows": int(tdnet_official_diag.get("dropped_rows", 0)),
        "tdnet_official_errors": tdnet_official_diag.get("errors", []),
        "raw_today_shape": tuple(raw_today.shape),
        "raw_today_columns": raw_today.columns.tolist(),
        "raw_yesterday_shape": tuple(raw_yesterday.shape),
        "raw_yesterday_columns": raw_yesterday.columns.tolist(),
        "td_today_shape": tuple(td_today.shape),
        "td_today_columns": td_today.columns.tolist(),
        "td_today_code_samples": td_today.get("code", pd.Series(dtype=object)).head(10).tolist(),
        "td_today_url_samples": td_today.get("document_url", pd.Series(dtype=object)).head(3).tolist(),
        "td_today_head": td_today.head(3),
        "td_yesterday_head": td_yesterday.head(3),
        "after_empty_filter_count": int(after_filter if len(td) > 0 else 0),
        "normalized_count": int(len(td_today) + len(td_yesterday) + len(td_code_specific) + len(tdnet_official)),
        "combined_before_dedupe_count": int(after_filter if len(td) > 0 else 0),
        "deduped_count": int(len(td)),
        "provider_combined_before_dedupe_count": int(after_filter if len(td) > 0 else 0),
        "provider_dedupe_after_count": int(len(td)),
        "dropped_by_empty_filter": int(dropped_by_empty_filter),
        "today_code_samples": today_code_samples,
        "today_url_samples": today_url_samples,
        "today_empty_url_count": empty_url_count,
        "today_valid_url_count": int(len(td_today) - empty_url_count),
        "pubdate_samples": pubdate_samples,
        "unique_pub_dates": uniq_dates_text,
        "max_date": str(max_date) if max_date else "なし",
        "prev_date": str(prev_date) if prev_date else "なし",
        "attached_url_rows": attached_url_rows,
        "signpost_in_candidates": signpost_in_candidates,
        "signpost_code_specific_count": signpost_code_specific_count,
        "signpost_attached_count": int(len(signpost_items)),
        "signpost_pdf_links": signpost_pdf_links,
        "birdman_in_candidates": birdman_in_candidates,
        "birdman_code_specific_raw_count": birdman_code_specific_raw_count,
        "birdman_code_specific_filtered_count": birdman_code_specific_filtered_count,
        "birdman_attached_count": int(len(birdman_items)),
        "birdman_attached_pubdates": birdman_attached_pubdates,
        "birdman_pdf_links": birdman_pdf_links,
    }
    if debug:
        info = df_out.attrs["yanoshin_debug_info"]
        st.write("【診断】disclosure_provider:", info["disclosure_provider"])
        st.write("【診断】fallback発動理由:", info["fallback_reasons"])
        st.write("【診断】Yanoshin成功URL数:", info["yanoshin_success_url_count"])
        st.write("【診断】Yanoshin失敗URL数:", info["yanoshin_failed_url_count"])
        st.write("【診断】Yanoshin normalize後有効件数:", info["yanoshin_valid_count"])
        st.write("【診断】公式TDnet試行日付:", info["tdnet_official_attempt_dates"])
        st.write("【診断】公式TDnet試行URL:", info["tdnet_official_attempt_urls"])
        st.write("【診断】公式TDnet 各ページstatus code:", info["tdnet_official_status_codes"])
        st.write("【診断】公式TDnet 各ページraw行数:", info["tdnet_official_raw_rows"])
        st.write("【診断】公式TDnet normalize後件数:", info["tdnet_official_normalized_count"])
        st.write("【診断】公式TDnet parser除外行数:", info["tdnet_official_dropped_rows"])
        if len(info["tdnet_official_errors"]) > 0:
            st.write("【診断】公式TDnet取得/parse失敗理由:", ", ".join(info["tdnet_official_errors"]))
        st.write("【診断】provider結合前件数:", info["provider_combined_before_dedupe_count"])
        st.write("【診断】dedupe後件数:", info["provider_dedupe_after_count"])
        st.write("【診断】取得URL:", info["url_today"], info["url_yesterday"])
        st.write("【診断】status code today/yesterday:", info["status_today"], info["status_yesterday"])
        st.write("【診断】Yanoshin取得成功件数:", info["success_count"])
        st.write("【診断】Yanoshin取得失敗件数:", info["failed_count"])
        if len(info["fetch_errors"]) > 0:
            st.write("【診断】Yanoshin取得失敗理由:", ", ".join(info["fetch_errors"]))
        st.write("【診断】Yanoshin件数 today:", info["td_today_count"])
        st.write("【診断】Yanoshin件数 yesterday:", info["td_yesterday_count"])
        st.write("【診断】コード指定補完対象日付:", info["target_dates"])
        st.write("【診断】Yanoshinコード指定補完 試行URL数:", info["code_specific_attempt_url_count"])
        st.write("【診断】Yanoshinコード指定補完 raw件数:", info["code_specific_raw_count"])
        st.write("【診断】Yanoshinコード指定補完 normalize後raw件数:", info["code_specific_normalized_raw_count"])
        st.write("【診断】Yanoshinコード指定補完 日付解釈可能件数:", info["code_specific_date_parseable_count"])
        st.write("【診断】Yanoshinコード指定補完 対象日付内件数:", info["code_specific_in_target_date_count"])
        st.write("【診断】Yanoshinコード指定補完 対象日付外除外件数:", info["code_specific_out_of_target_date_count"])
        st.write("【診断】Yanoshinコード指定補完 pubdate解釈不能除外件数:", info["code_specific_unparseable_date_count"])
        st.write("【診断】Yanoshinコード指定補完 取得件数:", info["code_specific_count"])
        st.write("【診断】Yanoshinコード指定補完 失敗件数:", info["code_specific_failed_count"])
        if len(info["code_specific_errors"]) > 0:
            st.write("【診断】Yanoshinコード指定補完 失敗理由:", ", ".join(info["code_specific_errors"]))
        st.write("【診断】today raw shape:", info["raw_today_shape"])
        st.write("【診断】today columns:", info["raw_today_columns"])
        if list(raw_today.columns) == ["Tdnet"] and len(raw_today) > 0:
            td0 = raw_today["Tdnet"].iloc[0]
            st.write("【診断】today Tdnet先頭要素type:", str(type(td0)))
            st.write("【診断】today Tdnet先頭要素(短縮):", str(td0)[:300])
        st.write("【診断】yesterday raw shape:", info["raw_yesterday_shape"])
        st.write("【診断】yesterday columns:", info["raw_yesterday_columns"])
        st.write("【診断】today normalize後 shape:", info["td_today_shape"])
        st.write("【診断】today normalize後 columns:", info["td_today_columns"])
        st.write("【診断】today codeサンプル10件:", info["td_today_code_samples"])
        st.write("【診断】today urlサンプル3件:", info["td_today_url_samples"])
        st.write("【診断】today head(3):")
        st.dataframe(info["td_today_head"])
        st.write("【診断】yesterday head(3):")
        st.dataframe(info["td_yesterday_head"])
        st.write("【診断】空フィルタ後の件数:", info["after_empty_filter_count"])
        st.write("【診断】normalize後の件数:", info["normalized_count"])
        st.write("【診断】Yanoshin結合前件数:", info["combined_before_dedupe_count"])
        st.write("【診断】Yanoshin結合後件数（重複除去後）:", info["deduped_count"])
        if info["td_today_count"] > 0 and info["deduped_count"] == 0:
            st.write(
                "【診断】Yanoshin normalize後の有効URLが0件です:",
                f"today={info['td_today_count']}, dropped_by_empty_filter={info['dropped_by_empty_filter']}",
            )
        st.write("【診断】today codeサンプル10件(候補キー適用後):", info["today_code_samples"])
        st.write("【診断】today urlサンプル3件(候補キー適用後):", info["today_url_samples"])
        st.write("【診断】today URL空件数:", info["today_empty_url_count"])
        st.write("【診断】today URL有効件数:", info["today_valid_url_count"])
        st.write("【診断】pubdateサンプル先頭10:", info["pubdate_samples"])
        st.write("【診断】pub_date_onlyユニーク（新しい順）:", info["unique_pub_dates"])
        st.write("【診断】新しい対象日:", info["max_date"])
        st.write("【診断】古い対象日:", info["prev_date"])
        if info["signpost_in_candidates"]:
            st.write("【診断】3996 コード指定補完取得件数:", info["signpost_code_specific_count"])
            st.write("【診断】3996 attach後 開示件数:", info["signpost_attached_count"])
            st.write("【診断】3996 PDFリンク1〜3:", info["signpost_pdf_links"])
        if info["birdman_in_candidates"]:
            st.write("【診断】7063 コード指定補完raw件数:", info["birdman_code_specific_raw_count"])
            st.write("【診断】7063 コード指定補完日付フィルタ後件数:", info["birdman_code_specific_filtered_count"])
            st.write("【診断】7063 attach後 開示件数:", info["birdman_attached_count"])
            st.write("【診断】7063 attachされたpubdate一覧:", info["birdman_attached_pubdates"])
            st.write("【診断】7063 PDFリンク1〜3:", info["birdman_pdf_links"])
        st.write("【診断】Yanoshin attach後 PDFリンクあり行数:", info["attached_url_rows"])

    return df_out


def _attach_empty_disclosures(df_in: pd.DataFrame) -> pd.DataFrame:
    df_out = df_in.copy()
    if "code" in df_out.columns:
        df_out["code"] = df_out["code"].apply(_normalize_company_code)

    df_out["開示件数"] = 0
    for i in range(3):
        df_out[f"開示タイトル{i+1}"] = ""
        df_out[f"PDFリンク{i+1}"] = ""

    df_out["_開示上位5"] = df_out.apply(lambda _row: [], axis=1)
    return df_out


def _short_yanoshin_error_message(exc: Exception) -> str:
    if isinstance(exc, requests.exceptions.HTTPError):
        response = getattr(exc, "response", None)
        status_code = getattr(response, "status_code", None)
        if status_code == 429:
            return "http 429"
        if isinstance(status_code, int) and 500 <= status_code <= 599:
            return f"http {status_code}"
        if status_code:
            return f"http {status_code}"
    if isinstance(exc, requests.exceptions.Timeout):
        return "timeout"
    if isinstance(exc, requests.exceptions.ConnectionError):
        return "connection error"
    if isinstance(exc, requests.exceptions.RequestException):
        return "request error"
    return exc.__class__.__name__


def safe_attach_disclosures(
    df_in: pd.DataFrame,
    debug: bool = False,
    *,
    jst_today: Optional[datetime.date] = None,
) -> Tuple[pd.DataFrame, Optional[str]]:
    try:
        df_out = attach_disclosures(df_in, debug=debug, jst_today=jst_today)
    except requests.exceptions.RequestException as exc:
        message = _short_yanoshin_error_message(exc)
        if debug:
            st.write("【診断】Yanoshin開示取得: 失敗")
            st.write("【診断】Yanoshin開示取得失敗理由:", message)
        return _attach_empty_disclosures(df_in), message

    failed_count = int(df_out.attrs.get("yanoshin_fetch_failed_count", 0))
    fetched_count = int(df_out.attrs.get("yanoshin_fetched_disclosure_count", 0))
    fetch_errors = df_out.attrs.get("yanoshin_fetch_errors", [])
    provider = df_out.attrs.get("disclosure_provider", "yanoshin" if fetched_count > 0 else "none")
    tdnet_official_count = int(df_out.attrs.get("tdnet_official_count", 0))
    attached_url_rows = int(df_out.attrs.get("yanoshin_attached_url_rows", 0))
    reason = ", ".join(dict.fromkeys(fetch_errors)) if len(fetch_errors) > 0 else ""

    official_errors = df_out.attrs.get("tdnet_official_diag", {}).get("errors", [])
    fallback_reasons = df_out.attrs.get("disclosure_fallback_reasons", [])
    if official_errors and (fetched_count > 0 or tdnet_official_count > 0):
        return df_out, "partial: official TDnet " + ", ".join(dict.fromkeys(official_errors))

    if provider == "mixed" and tdnet_official_count > 0:
        if not fallback_reasons:
            return df_out, None
        if debug:
            st.write("【診断】適時開示取得: Yanoshin + 公式TDnet")
        return df_out, "tdnet_official_partial"

    if provider == "tdnet_official" and tdnet_official_count > 0:
        if debug:
            st.write("【診断】適時開示取得: 公式TDnet")
        return df_out, "tdnet_official_all"

    if provider != "none" and attached_url_rows == 0:
        if debug:
            st.write("【診断】適時開示取得: 候補銘柄該当なし")
        return df_out, "disclosures_no_candidate"

    if not official_errors and tdnet_official_count == 0 and fetched_count == 0:
        # Successfully retrieved empty official lists are a valid no-disclosure day.
        return df_out, "disclosures_no_candidate"

    if failed_count > 0 and fetched_count > 0:
        message = f"partial: {reason}" if reason else "partial: request error"
        if debug:
            st.write("【診断】Yanoshin開示取得: 一部失敗")
        return df_out, message

    if failed_count > 0:
        message = reason if reason else "request error"
        if debug:
            st.write("【診断】Yanoshin開示取得: 失敗")
        return df_out, message

    if fetched_count == 0:
        if debug:
            st.write("【診断】Yanoshin開示取得: 0件")
        return df_out, "no disclosure data"

    return df_out, None


RESULT_DISPLAY_COLUMNS = [
    "code", "name", "pct", "volume",
    "開示件数",
    "開示タイトル1", "PDFリンク1",
    "開示タイトル2", "PDFリンク2",
    "開示タイトル3", "PDFリンク3",
]


def _prepare_results_display_dataframe(df_in: pd.DataFrame) -> pd.DataFrame:
    df_show = df_in.copy()

    if "pct" in df_show.columns:
        df_show["pct"] = df_show["pct"].apply(lambda x: "" if pd.isna(x) else f"{float(x):.2f}")
    if "volume" in df_show.columns:
        df_show["volume"] = df_show["volume"].apply(lambda x: "" if pd.isna(x) else f"{int(x):,}")
    if "開示件数" in df_show.columns:
        df_show["開示件数"] = df_show["開示件数"].apply(lambda x: "" if pd.isna(x) else str(int(x)))

    return _add_sbi_stock_links_for_display(df_show.reindex(columns=RESULT_DISPLAY_COLUMNS))


# ========= Kabutan PTS =========

PTS_URL_TEMPLATE = "https://s.kabutan.jp/warnings/pts_night_price_increase/?page={page}"

NORMAL_DAILY_PRICE_LIMITS = [
    (100, 30),
    (200, 50),
    (500, 80),
    (700, 100),
    (1000, 150),
    (1500, 300),
    (2000, 400),
    (3000, 500),
    (5000, 700),
    (7000, 1000),
    (10000, 1500),
    (15000, 3000),
    (20000, 4000),
    (30000, 5000),
    (50000, 7000),
    (70000, 10000),
    (100000, 15000),
    (150000, 30000),
    (200000, 40000),
    (300000, 50000),
    (500000, 70000),
    (700000, 100000),
    (1000000, 150000),
    (1500000, 300000),
    (2000000, 400000),
    (3000000, 500000),
    (5000000, 700000),
    (7000000, 1000000),
    (10000000, 1500000),
    (15000000, 3000000),
    (20000000, 4000000),
    (30000000, 5000000),
    (50000000, 7000000),
]


def fetch_pts_page(page: int) -> str:
    url = PTS_URL_TEMPLATE.format(page=page)
    # 403対策（必要な場合だけ効く）
    headers = {"User-Agent": "Mozilla/5.0"}
    r = requests.get(url, headers=headers, timeout=20)
    r.raise_for_status()
    return r.text


def _has_stop_high_marker(*texts: str) -> bool:
    for text in texts:
        compact = re.sub(r"\s+", "", _safe_text(text))
        if compact == "":
            continue
        if re.search(r"[SＳ](?:ｹ|ケ)?", compact):
            return True
    return False


def _get_normal_daily_price_limit(base_price: Optional[float]) -> Optional[float]:
    if base_price is None or pd.isna(base_price):
        return None
    try:
        price = float(base_price)
    except Exception:
        return None
    if price < 0:
        return None

    for upper_bound, limit_width in NORMAL_DAILY_PRICE_LIMITS:
        if price < float(upper_bound):
            return float(limit_width)
    return 10000000.0


def _is_stop_high_by_price(close_price: Optional[float], pts_price: Optional[float]) -> bool:
    if close_price is None or pts_price is None:
        return False
    if pd.isna(close_price) or pd.isna(pts_price):
        return False

    # Kabutan の S マーカーが欠ける場合の fallback。JPX の通常制限値幅のみを扱う。
    limit_width = _get_normal_daily_price_limit(close_price)
    if limit_width is None:
        return False

    stop_high_price = float(close_price) + float(limit_width)
    return float(pts_price) + 1e-9 >= stop_high_price


def parse_pts_page(html: str) -> pd.DataFrame:
    soup = BeautifulSoup(html, "html.parser")
    table = soup.select_one("div.gray-sticky-table table")
    if table is None:
        return pd.DataFrame()

    tbody = table.find("tbody")
    if tbody is None:
        return pd.DataFrame()

    rows = []
    for tr in tbody.find_all("tr"):
        th = tr.find("th")
        tds = tr.find_all("td")
        if th is None or len(tds) < 4:
            continue

        th_text = th.get_text(" ", strip=True)
        m = re.search(r"(?<![A-Za-z0-9])(\d{4}|\d{3}[A-Za-z])(?![A-Za-z0-9])", th_text)
        if m is None:
            continue
        code = m.group(1).upper()
        name = th_text.replace(code, "").strip()

        close_price = _to_float_number(tds[0].get_text(strip=True))
        pts_price = _to_float_number(tds[1].get_text(strip=True))

        pct_raw = tds[2].get_text(strip=True)
        pct = _to_float_pct(pct_raw)

        volume = _to_int(tds[3].get_text(strip=True))

        # Kabutan は騰落率セルを複数 span に分けており、S / Sｹ が数値に密着して出ることがある。
        tds_text = " ".join([td.get_text(" ", strip=True) for td in tds])
        pct_text = tds[2].get_text(" ", strip=True)
        is_stop_high = _has_stop_high_marker(pct_raw, pct_text, tds_text) or _is_stop_high_by_price(
            close_price,
            pts_price,
        )

        rows.append(
            {
                "code": code,
                "name": name,
                "pct": pct,
                "volume": volume,
                "close_price": close_price,
                "pts_price": pts_price,
                "pct_raw": pct_raw,
                "is_stop_high": is_stop_high,
            }
        )

    return pd.DataFrame(rows)


def crawl_until_below_threshold(pct_threshold: float, max_pages: int, debug: bool = False) -> Tuple[pd.DataFrame, int]:
    all_df = []
    last_page = 0

    for page in range(1, max_pages + 1):
        html = fetch_pts_page(page)
        df = parse_pts_page(html)
        last_page = page

        if df is None or len(df) == 0:
            if debug:
                st.write(f"【診断】Kabutan page={page}: 0件（停止）")
            break

        mx = None
        if "pct" in df.columns:
            mx0 = df["pct"].max(skipna=True)
            if mx0 is not None and not pd.isna(mx0):
                try:
                    mx = float(mx0)
                except Exception:
                    mx = None

        all_df.append(df)

        if debug:
            st.write(f"【診断】Kabutan page={page}: max pct =", mx if mx is not None else "None/NaN")

        if mx is None or mx < pct_threshold:
            break

    if len(all_df) == 0:
        return pd.DataFrame(), last_page

    out = pd.concat(all_df, ignore_index=True)
    return out, last_page


def filter_candidate_stocks(
    df: pd.DataFrame,
    pct_min: float,
    vol_min: int,
    ignore_volume_for_stop_high: bool,
) -> pd.DataFrame:
    df2 = df.dropna(subset=["pct"]).copy()

    is_stop_high = df2["is_stop_high"].fillna(False) == True
    passes_pct_filter = df2["pct"] >= float(pct_min)

    # 現在の repo にある「出来高系」閾値は volume のみ。
    # 将来、売買代金下限などを追加する場合もこの mask に寄せると、
    # 「ストップ高は出来高条件を無視」の適用範囲を同じ分岐で明示できる。
    passes_volume_filters = (df2["volume"] >= int(vol_min)).fillna(False)

    if ignore_volume_for_stop_high:
        volume_mask = is_stop_high | passes_volume_filters
    else:
        volume_mask = passes_volume_filters

    final_mask = passes_pct_filter & volume_mask
    return df2[final_mask].copy()


# ========= UI =========

if _fetch_requested:
    try:
        pct_min_val = _to_float_pct(pct_min)
        vol_min_val = _to_int(vol_min)
        max_pages_val = _to_int(max_pages)

        if pct_min_val is None:
            raise ValueError(f"上昇率(%)の下限が解釈できません: {pct_min}")
        if vol_min_val is None:
            raise ValueError(f"出来高の下限が解釈できません: {vol_min}")
        if max_pages_val is None or max_pages_val <= 0:
            raise ValueError(f"最大ページ数が解釈できません: {max_pages}")

        df, last_page = crawl_until_below_threshold(
            pct_threshold=float(pct_min_val),
            max_pages=int(max_pages_val),
            debug=debug,
        )

        if debug:
            parsed_stop_high_count = 0
            if "is_stop_high" in df.columns and len(df) > 0:
                parsed_stop_high_count = int(df["is_stop_high"].fillna(False).sum())
            st.write("【診断】ビルド識別子:", APP_BUILD_ID)
            st.write("【診断】取得したPTS行数:", int(len(df)))
            st.write("【診断】parse直後 is_stop_high=True 件数:", parsed_stop_high_count)
            if len(df) > 0:
                st.write("【診断】parse直後 head(20):")
                st.dataframe(
                    df.reindex(
                        columns=["code", "name", "pct", "volume", "close_price", "pts_price", "is_stop_high"]
                    ).head(20),
                    hide_index=True,
                )

        df2 = filter_candidate_stocks(
            df=df,
            pct_min=float(pct_min_val),
            vol_min=int(vol_min_val),
            ignore_volume_for_stop_high=ignore_volume_for_stop_high,
        )

        if debug:
            filtered_stop_high_count = 0
            if "is_stop_high" in df2.columns and len(df2) > 0:
                filtered_stop_high_count = int(df2["is_stop_high"].fillna(False).sum())
            st.write("【診断】filter後の行数:", int(len(df2)))
            st.write("【診断】filter後 is_stop_high=True 件数:", filtered_stop_high_count)
            if len(df2) > 0:
                st.write("【診断】filter後 head(20):")
                st.dataframe(
                    df2.reindex(
                        columns=["code", "name", "pct", "volume", "close_price", "pts_price", "is_stop_high"]
                    ).head(20),
                    hide_index=True,
                )

        df2, disclosure_error = safe_attach_disclosures(df2, debug=debug)
        if disclosure_error is None:
            if debug:
                st.write("【診断】適時開示取得: 成功（公式TDnetで確認）")
        elif disclosure_error == "tdnet_official_partial":
            st.warning("Yanoshinの一部取得に失敗したため、公式TDnetの取得結果で補完しています。")
        elif disclosure_error == "tdnet_official_all":
            st.warning("Yanoshinが利用できないため、公式TDnetから開示情報を取得しました。")
        elif disclosure_error == "disclosures_no_candidate":
            st.info("適時開示は取得できましたが、候補銘柄に紐づく開示はありませんでした。")
        elif disclosure_error.startswith("partial: official TDnet "):
            st.warning("公式TDnetの確認を完了できませんでした。取得できた開示のみ表示しており、抜けがある可能性があります。もう一度取得してください。")
        elif disclosure_error.startswith("partial:"):
            st.warning("一部の適時開示取得に失敗しました。取得できた開示のみ表示しています。")
        else:
            st.warning("適時開示の取得に失敗しました。PTS一覧のみ表示しています。")

        disclosure_info = df2.attrs.get("yanoshin_debug_info", {})
        disclosure_dates = disclosure_info.get("target_dates", [])
        if disclosure_dates:
            st.caption("開示の対象日（日本時間）: " + " / ".join(disclosure_dates))

        hit = df2[df2["開示件数"] > 0].copy()
        st.write(f"【集計】開示あり: {len(hit)} / 開示なし: {len(df2) - len(hit)}")
        ignore_note = " ※ストップ高は出来高条件を無視" if ignore_volume_for_stop_high else ""
        st.success(
            f"{last_page}ページ目まで巡回。抽出 {len(df2)} 件（pct>={pct_min_val}, volume>={vol_min_val}{ignore_note}）"
        )

        df_show = df2.sort_values(
            by=["pct", "volume", "is_stop_high"],
            ascending=[False, False, False],
            kind="mergesort",
        ).reset_index(drop=True)

        if debug:
            st.write("【診断】表示直前ソート確認 head(10):")
            st.dataframe(df_show[["pct", "volume", "is_stop_high"]].head(10), hide_index=True)

        df_show_display = _prepare_results_display_dataframe(df_show)

        def _linkcol(colname: str):
            try:
                return st.column_config.LinkColumn(colname, display_text="PDF")
            except TypeError:
                return st.column_config.LinkColumn(colname)

        def _stock_linkcol(colname: str):
            try:
                return st.column_config.LinkColumn(colname, display_text=r"#sbi_display_name=(.*)$")
            except TypeError:
                return st.column_config.LinkColumn(colname)

        st.dataframe(
            df_show_display,
            use_container_width=True,
            hide_index=True,
            column_config={
                "name": _stock_linkcol("企業名"),
                "PDFリンク1": _linkcol("PDFリンク1"),
                "PDFリンク2": _linkcol("PDFリンク2"),
                "PDFリンク3": _linkcol("PDFリンク3"),
            },
        )

        # 詳細（最大5件）
        for _, row in hit.iterrows():
            code = row.get("code", "")
            name = row.get("name", "")
            items = row.get("_開示上位5", [])
            total = int(row.get("開示件数", 0))

            note = ""
            if total > 5:
                note = f"（全{total}件のうち上位5件のみ表示）"

            with st.expander(f"{code} {name} の適時開示 {note}"):
                for it in items:
                    t = _safe_text(it.get("title", ""))
                    u = _safe_text(it.get("url", ""))
                    if u:
                        st.markdown(f"- [{t}]({u})")
                    else:
                        st.markdown(f"- {t}")

    except Exception as e:
        st.error(f"取得に失敗しました: {e}")
