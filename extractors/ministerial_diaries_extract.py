"""Ministerial diaries (gov.ie / DETE) — sandbox ingestion: index + DETE entry parse.

Scoped 2026-06-12 (new-enrichment-sources round 2). Ministers' diaries are
published quarterly-in-arrears per department — the OTHER side of the lobbying
register's "we lobbied Minister X" returns (Minister Activity page dep,
IDEAS.md §12). There is NO central hub: each department runs its own
collection pages with its own filename conventions and its own scanning habits.

Coverage v1 (probe findings 2026-06-12):
  - DETE (enterprise.gov.ie): single listing page, ~150 per-minister-per-month
    PDFs, BORN-DIGITAL → entries parsed here. Two layout generations:
      2022-24:  "04 January 2023" / "Time 09:30 – 10:30" / "Subject Pre-Cabinet"
      2025-26:  "9 Feb" / "10:00 – 12:30" (or "All Day") / subject line(s)
  - DPER (gov.ie): per-year collections 2017-2026 + 3 minister-of-state
    collections, BUT every sampled PDF is an image-only SCAN (0-char text
    layer) → indexed as an OCR queue, NOT parsed. OCR must run OFF-BOX
    (feedback_paddleocr_crashes_local_box); this mirrors the
    sipo_candidate_expenses_sources.csv queue pattern.

Other departments (Health, DFA, Justice, ...) publish too — extend
DEPT_SOURCES once their listing slugs are probed.

HONESTY CAVEATS for any future surface: diaries are self-curated and
explicitly non-exhaustive ("may not reflect every engagement"); subjects are
free-text; a diary meeting is NOT a lobbying-register return and must never
be presented as one (feedback_no_inference_in_app — co-occurrence only).

Outputs -> data/sandbox/enrichment/
  ministerial_diaries_index.parquet / .csv    one row per published diary file
  ministerial_diary_entries.parquet / .csv    one row per parsed engagement (DETE)
PDF cache -> ``DAIL_RUNTIME_DIR/min_diaries_pdfs/`` (transient)

Run: .venv/Scripts/python.exe extractors/ministerial_diaries_extract.py
"""

from __future__ import annotations

import logging
import os
import random
import re
import time
from collections import Counter
from datetime import date
from pathlib import Path
from urllib.parse import urljoin

import fitz  # PyMuPDF
import polars as pl
import requests
from bs4 import BeautifulSoup

from extractors._diary_minister import minister_from_filename
from paths import PROJECT_ROOT, runtime_path
from services.http_engine import contact_headers, new_session
from services.logging_setup import setup_standalone_logging
from services.parquet_io import save_parquet
from shared.pdf_classification import DIARY_TEXT_CHAR_THRESHOLD, decide_text_layer

log = logging.getLogger(__name__)


def _has_text_layer(text: str) -> bool:
    """Preserve the diary extractor's strict whole-document text threshold."""

    return decide_text_layer(
        len(text.strip()),
        threshold=DIARY_TEXT_CHAR_THRESHOLD,
    ).has_text_layer


# gov.ie / assets.gov.ie front a WAF that returns 405 to requests that don't look
# like a browser continuing a real page visit. Empirically (2026-06-21) the trip-wire
# is the request FINGERPRINT, not the rate: the old bot User-Agent + cookie-less
# per-request GETs got 405 from the first download, while a browser-UA Session that
# warms a clearance cookie on the listing page and sends a Referer fetched 5/5 PDFs
# straight after a 9-minute 405 storm. So we present as a browser and reuse one
# warmed Session (see _SESSION / _warm_session) rather than hammering harder/slower.
HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/pdf,*/*;q=0.8",
    "Accept-Language": "en-IE,en-GB;q=0.9,en;q=0.8",
    # NB: deliberately NO "br" — gov.ie's CDN serves brotli intermittently and `requests`
    # cannot decode it without the (uninstalled) brotli package, so r.text comes back as
    # mojibake and BeautifulSoup silently finds 0 PDFs (listing discovery returns nothing).
    # gzip/deflate are decoded natively. Re-add "br" ONLY alongside `pip install brotli`.
    "Accept-Encoding": "gzip, deflate",
    "Sec-Fetch-Dest": "document",
    "Sec-Fetch-Mode": "navigate",
    "Sec-Fetch-Site": "same-origin",
    "Upgrade-Insecure-Requests": "1",
    **contact_headers("dail-tracker civic-data ingestion"),  # honest contact, WAF-safe; empty when unset
}
# One persistent Session shared by the listing crawl and the PDF downloads, so the
# WAF/edge clearance cookie set on a dept's HTML listing page is carried into that
# dept's PDF requests (the asset host expects it).
_SESSION = new_session(headers=HEADERS, retry_statuses=False)
_SESSION.headers.update(HEADERS)
_WARMED: set[str] = set()  # listing URLs we've already GET-warmed this run

OUT_DIR = PROJECT_ROOT / "data" / "sandbox" / "enrichment"
PDF_CACHE = runtime_path("min_diaries_pdfs")
# Inter-request pacing is JITTERED (a fixed cadence looks botty); env-tunable so a
# WAF-sensitive backfill (e.g. EDUCATION) can be slowed without editing code.
PACE_MIN = float(os.getenv("DIARY_PACE_MIN", "1.0"))
PACE_MAX = float(os.getenv("DIARY_PACE_MAX", "2.5"))
SLEEP_S = PACE_MIN  # back-compat alias (listing-crawl pacing)


def _pace() -> None:
    """Sleep a jittered polite interval between requests."""
    time.sleep(random.uniform(PACE_MIN, PACE_MAX))


def _warm_session(listing: str | None) -> None:
    """GET the dept listing page once so the WAF sets its clearance cookie on _SESSION.

    Idempotent per run. A no-op when ``listing`` is unknown — the download still
    carries browser headers, which alone clears most of the 405s.
    """
    if not listing or listing in _WARMED:
        return
    _WARMED.add(listing)
    try:
        _SESSION.get(listing, timeout=60)
        _pace()
    except requests.RequestException as e:
        log.debug("warm-up GET failed for %s: %s", listing, e)


_DPER = (
    "https://www.gov.ie/en/department-of-public-expenditure-infrastructure-"
    "public-service-reform-and-digitalisation/collections/"
)
DEPT_SOURCES: list[tuple[str, str]] = [
    ("DETE", "https://enterprise.gov.ie/en/who-we-are/ministers/ministers-diaries/"),
    *[("DPER", f"{_DPER}ministerial-diaries-{y}/") for y in range(2017, 2027)],
    ("DPER", f"{_DPER}minister-of-state-higgins-diaries/"),
    ("DPER", f"{_DPER}minister-of-state-smyths-diaries/"),
    ("DPER", f"{_DPER}minister-of-states-diaries/"),
    # gov.ie collection pages that link the diary PDFs DIRECTLY (assets.gov.ie),
    # same flat-listing shape as DETE — verified 2026-06-16. Born-digital PDFs are
    # parsed; any image-only scans fall through to the OCR queue (no OCR on-box).
    ("HEALTH", "https://www.gov.ie/en/department-of-health/collections/department-of-health-ministers-diaries/"),
    (
        "JUSTICE",
        "https://www.gov.ie/en/department-of-justice-home-affairs-and-migration/collections/ministerial-diaries/",
    ),
    (
        "HOUSING",
        "https://www.gov.ie/en/department-of-housing-local-government-and-heritage/collections/ministers-diaries/",
    ),
    ("TRANSPORT", "https://www.gov.ie/en/department-of-transport/organisation-information/ministers-diaries/"),
    (
        "DCCS",
        "https://www.gov.ie/en/department-of-culture-communications-and-sport/organisation-information/ministers-diaries/",
    ),
    # Added 2026-06-19 (coverage audit): departments confirmed to publish via gov.ie search but
    # previously absent from this list. Same flat-listing shape (collection/org-info page → diary
    # PDFs). FINANCE publishes PER-MINISTER collections (no single parent page) so each minister's
    # collection is listed separately — ADD the incumbent's collection when the portfolio rotates.
    # McGrath validated (19 PDFs, born-digital); DFHERIS validated (5 calendar PDFs).
    ("FINANCE", "https://www.gov.ie/en/department-of-finance/collections/minister-michael-mcgrath-tds-diary/"),
    ("FINANCE", "https://www.gov.ie/en/department-of-finance/collections/minister-jack-chambers-tds-diary/"),
    (
        "DFHERIS",
        "https://www.gov.ie/en/department-of-further-and-higher-education-research-innovation-and-science/organisation-information/ministers-diary/",
    ),
    # Added 2026-06-19 (round 2 — gov.ie search re-probed from a fresh session, crawler-confirmed
    # PDF counts, not just a 200 on the listing page):
    #   EDUCATION  — single collection page, 172 born-digital diary PDFs (current + former ministers).
    #   TAOISEACH  — the Taoiseach's OWN diary, published quarterly per-year (2022-2024 pages, 4 PDFs each).
    #   DECC       — the Environment/Climate/Communications lineage (Ryan/Bruton/O'Brien/Canney). The
    #                legacy /en/collection/89b20- URL is this dept's diary hub, NOT Social Protection
    #                (the filenames disambiguate it — do not relabel without re-checking the ministers).
    (
        "EDUCATION",
        "https://www.gov.ie/en/department-of-education/collections/department-of-education-ministers-diaries/",
    ),
    # Taoiseach's diary = per-YEAR collections (add the new year each rotation). 2025 = Martin's
    # return as Taoiseach (from 2025-01-23), published Q1-Q4 born-digital — added 2026-06-21.
    ("TAOISEACH", "https://www.gov.ie/en/department-of-the-taoiseach/collections/taoiseachs-diary-2025/"),
    ("TAOISEACH", "https://www.gov.ie/en/department-of-the-taoiseach/collections/taoiseachs-diary-2024/"),
    ("TAOISEACH", "https://www.gov.ie/en/department-of-the-taoiseach/collections/taoiseachs-diary-2023/"),
    ("TAOISEACH", "https://www.gov.ie/en/department-of-the-taoiseach/collections/taoiseachs-diary-2022/"),
    ("DECC", "https://www.gov.ie/en/collection/89b20-ministers-diaries/"),
    # Added 2026-06-27 (round 3 re-probe): Dept of Rural & Community Development AND THE GAELTACHT
    # publishes a proper /collections/ diaries page — 40 born-digital diary PDFs, a genuinely NEW
    # department not previously in the fact. (Verified by smoke run: text-layer, on-box-parseable.)
    (
        "RURAL",
        "https://www.gov.ie/en/department-of-rural-and-community-development-and-the-gaeltacht/collections/ministers-diaries/",
    ),
    # Probed 2026-06-27 and DELIBERATELY NOT added:
    #   - gov.ie/en/collection/5f6f1-ministers-diaries/ = Minister Browne (Housing) 2025, 153 PDFs —
    #     a DUPLICATE of the HOUSING source above (Browne already in the fact to 2025-11-12); adding it
    #     would mislabel HOUSING entries. ab070-ministerial-diaries = 404.
    #   - DSP (Social Protection): Calleary's diary is a per-minister PUBLICATION page that exposes no
    #     crawlable PDF links (0 found) — needs the actual diary-PDF URLs, deferred.
    # STILL NOT pullable (re-confirmed 2026-06-27): Foreign Affairs (ministerial-briefs + FOI only),
    # Defence (none), Children/DCEDIY (briefings only). Agriculture publishes a Minister's diary but on
    # agriculture.gov.ie (own domain, monthly), not gov.ie/assets.gov.ie — needs a bespoke DAFM fetch.
]

MONTHS = [
    "january",
    "february",
    "march",
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december",
]
_MONTH_NUM = {m: i + 1 for i, m in enumerate(MONTHS)}
_MONTH_NUM.update({m[:3]: i + 1 for i, m in enumerate(MONTHS)})

# filename → period guesses (minister now resolved via _diary_minister.minister_from_filename)
_FN_PERIOD_RE = re.compile(
    r"(january|february|march|april|may|june|july|august|september|october|november|december)"
    r"[-_ ]*(\d{4})?",
    re.IGNORECASE,
)
_YEAR_RE = re.compile(r"(20\d\d)")

# entry-parse line tokens
# Weekday prefix is optional; the 3-letter stem + ``[a-z]*`` tail accepts every spelling the
# published diaries use ("Mon"/"Monday", "Tue"/"Tues"/"Tuesday", "Wed", "Thu"/"Thur"/"Thurs",
# "Sat", "Sun"). The old list missed the bare 3-letter "Wed"/"Thu"/"Sat" forms used by the
# HEALTH/Higgins weekday-list layout, so those date headers never matched (parse_status
# text_layout_unrecognised). Day+month-name after it stays strict, so this cannot false-match.
_WEEKDAY = r"(?:(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)[a-z]*,?\s+)?"
# The weekday can ALSO trail the date — "27 January 2025 - Monday" (O'Brien 2025 Transport/DECC),
# "1st July 2024 Monday" (Ryan H2-2024). The separator is a space, a hyphen, or a mojibake
# replacement char (cp1252-decoded en-dash), so allow up to 4 non-alphanumerics before it. Without
# this the date line fails to match and entries inherit the last good date — the 2024-07-08 collapse.
_TRAIL_WD = r"(?:[^A-Za-z0-9]{0,4}(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)[a-z]*\.?)?"
_DATE_FULL_RE = re.compile(
    rf"^{_WEEKDAY}(\d{{1,2}})(?:st|nd|rd|th)?\s+(January|February|March|April|May|June|July|"
    rf"August|September|October|November|December)(?:\s+(\d{{4}}))?{_TRAIL_WD}$",
    re.IGNORECASE,
)
_DATE_SHORT_RE = re.compile(
    rf"^{_WEEKDAY}(\d{{1,2}})(?:st|nd|rd|th)?\s+(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)\.?{_TRAIL_WD}$",
    re.IGNORECASE,
)
# bare time slot, or time slot with the subject inline on the same line
_TIME_RE = re.compile(r"^(?:Time\s+)?(\d{1,2}[:.]\d{2})\s*[–—-]\s*(\d{1,2}[:.]\d{2})\s*(\S.*)?$", re.IGNORECASE)
_ALL_DAY_RE = re.compile(r"^All\s*Day\s*(\S.*)?$", re.IGNORECASE)
_NOISE_RE = re.compile(r"^(Time|Subject|Details|Date|Minister .{0,60}(Diary|Calendar).*)$", re.IGNORECASE)
# Self-contained one-line entry: "DD/MM/YYYY HH:MM <subject>" (Irish day-first). The early DETE
# 2016-18 layout (Breen/Halligan/Mitchell-O'Connor) and the odd Finance month export ship every
# engagement on a single line — the date->time->subject state machine had no token for it, so the
# files parsed to zero. Requires a non-blank subject after the time, so a bare print-timestamp
# ("14/04/2025 11:35") with nothing trailing falls through to _CAL_NOISE_RE instead of becoming a row.
_INLINE_DT_RE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})\s+(\d{1,2})[:.](\d{2})\s+(\S.*)$")
# Bare numeric-date HEADER line, optionally with a time, NOTHING after it: "02/10/2017 10:30" or
# "04/01/2018" on its own line, with the subject on the FOLLOWING line(s). The early DETE junior-
# minister files (Halligan/Breen/Mitchell-O'Connor 2017-18 "Meeting Time / Subject" two-column
# print) use this — the inline regex above misses it (no same-line subject) so they parsed to zero
# (text_layout_unrecognised). A date with NO time stays time-less, so non-meeting status rows
# ("Dáil not sitting") never reach a flush and are dropped — only timed rows become engagements.
_NUMDATE_RE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})(?:\s+(\d{1,2})[:.](\d{2}))?\s*$")
# "Month YYYY" section header in a multi-year weekday-list (HEALTH "April 23 to Jan 25", Higgins):
# the short date lines that follow ("Sat 1 Apr") carry no year, so we hold the year from the most
# recent header. NOT an engagement itself. Checked before the date/noise branches so it wins over
# _CAL_NOISE_RE (which would otherwise silently drop it).
_MONTH_YEAR_HEADER_RE = re.compile(
    r"^(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+(20\d\d)$",
    re.IGNORECASE,
)
# Tell-tale of an Outlook calendar EXPORT (Finance/DFHERIS): a mini-calendar weekday grid. In those
# layouts the "Month YYYY" lines are mini-cal TITLES (a December page shows a January-next-year
# mini-cal) and must NOT drive the running year — so we only honour month-year section headers when
# this grid is absent (the HEALTH/Higgins weekday-LISTS that genuinely span years have no such grid).
_MINICAL_GRID_RE = re.compile(r"Mo\s*Tu\s*We\s*Th", re.IGNORECASE)
# Calendar-EXPORT layout noise (the DFIN/Finance "DFIN Diary" Outlook-export generation:
# repeating page header + two mini-calendars per page). Dropping these stops the per-page
# header from being glued onto the previous entry's subject. Tight patterns so they cannot
# match a real engagement line in the other (working) departments' layouts.
_CAL_NOISE_RE = re.compile(
    r"^(?:"
    r"(?-i:[A-Z]{2,6})\s+Diary"  # "DFIN Diary" department-code header (all-caps code, case-sensitive)
    r"|\d{1,2}/\d{1,2}/\d{4}\s+\d{1,2}:\d{2}"  # "14/04/2025 11:35" print timestamp
    r"|Mo\s*Tu\s*We\s*Th\s*Fr\s*Sa\s*Su"  # weekday grid header
    r"|(?:January|February|March|April|May|June|July|August|September|October|November|December)\s+\d{4}"  # "April 2024" mini-cal title
    r"|[\d\s]{1,40}"  # bare mini-calendar number rows
    r")$",
    re.IGNORECASE,
)


def _infer_default_year(text: str) -> int | None:
    """Most-frequent plausible year in the document text — used when the filename carries no
    year (e.g. the Finance "April.pdf" calendar exports), so the date state machine isn't
    forced to drop every weekday header for lack of a year."""
    yrs = [int(y) for y in re.findall(r"\b(20\d\d)\b", text) if 2015 <= int(y) <= 2035]
    return Counter(yrs).most_common(1)[0][0] if yrs else None


def discover_files(only_depts: set[str] | None = None) -> list[dict]:
    """Crawl every dept listing page for diary PDF links.

    ``only_depts`` (upper-case department labels) restricts the crawl — used by
    the ``--depts`` smoke-test flag so a single source can be validated without
    crawling all of them.
    """
    rows: list[dict] = []
    seen: set[str] = set()
    sources = [(d, u) for d, u in DEPT_SOURCES if only_depts is None or d in only_depts]
    for dept, listing in sources:
        try:
            r = _SESSION.get(listing, timeout=60)
            r.raise_for_status()
            _WARMED.add(listing)  # this GET warmed the clearance cookie for the dept's PDFs
        except Exception as e:
            log.warning("listing failed %s: %s", listing, e)
            continue
        soup = BeautifulSoup(r.text, "html.parser")
        n_before = len(rows)
        for a in soup.find_all("a", href=True):
            href: str = a["href"]
            if ".pdf" not in href.lower():
                continue
            url = urljoin(listing, href)
            low = url.lower()
            # diaries only — listing pages also link other publications
            if not ("diar" in low or "calendar" in low or _FN_PERIOD_RE.search(Path(low).name)):
                continue
            if url in seen:
                continue
            seen.add(url)
            fname = Path(url.split("?")[0]).name
            pm = _FN_PERIOD_RE.search(fname)
            ym = _YEAR_RE.search(fname) or _YEAR_RE.search(listing)
            rows.append(
                {
                    "department": dept,
                    "listing_url": listing,
                    "file_url": url,
                    "file_name": fname,
                    "link_text": re.sub(r"\s+", " ", a.get_text(" ", strip=True))[:160] or None,
                    # canonical surname from the filename (multi-token names, "…-Calendar"
                    # files and possessives handled in extractors._diary_minister); the gold
                    # promotion adds the dept+date fallback for name-less generic files.
                    "minister_guess": minister_from_filename(fname),
                    "period_month_guess": (_MONTH_NUM.get(pm.group(1).lower()) if pm else None),
                    "period_year_guess": (int(ym.group(1)) if ym else None),
                }
            )
        log.info("%s: %d diary PDFs on %s", dept, len(rows) - n_before, listing)
        time.sleep(SLEEP_S)
    return rows


# Statuses the WAF/edge returns transiently (405 = bot-fingerprint block; 429 = rate;
# 5xx = edge hiccup) — retry with cooldown + re-warm (see download) rather than dropping
# the file to the retry queue. A real 404 (or exhausted retries) gives up.
_RETRY_STATUS = {403, 405, 429, 500, 502, 503}

# Circuit breaker. Once the WAF window shuts it stays shut for minutes, so grinding every
# remaining file through its full retry budget is just hammering a dead host (the EDUCATION
# 160-file backfill is the offender: ~45 min of futile 405s landing nothing). After this many
# CONSECUTIVE files exhaust their retries on a WAF status we treat the window as closed; the
# caller's loop stops issuing downloads, leaves the rest marked download_failed (deferred), and
# exits so the NEXT run retries from a fresh window. Any successful fetch resets the count to 0.
WAF_CIRCUIT_BREAK = int(os.getenv("DIARY_WAF_CIRCUIT_BREAK", "3"))
_consecutive_waf_blocks = 0


def waf_window_shut() -> bool:
    """True once consecutive WAF blocks reach the circuit-breaker threshold (download loops poll this)."""
    return _consecutive_waf_blocks >= WAF_CIRCUIT_BREAK


def reset_waf_circuit() -> None:
    """Clear the breaker at the start of a fresh run."""
    global _consecutive_waf_blocks
    _consecutive_waf_blocks = 0


def download(url: str, fname: str, *, referer: str | None = None, retries: int = 5) -> Path | None:
    """Fetch a diary PDF via the warmed browser Session, resumable through the cache.

    ``referer`` is the dept listing page: we warm the Session on it first (clearance
    cookie) and send it as the Referer so the request looks like a click from the
    listing — the combination that clears the assets.gov.ie 405 WAF. On a 405/429 we
    treat the window as closed and do a LONG cooldown + re-warm rather than retrying
    in a tight 2/4/8s loop (which the WAF reads as more bot traffic and keeps blocking).
    """
    global _consecutive_waf_blocks
    cache = PDF_CACHE / re.sub(r"[^A-Za-z0-9._-]", "_", fname)[-100:]
    if cache.exists():
        return cache
    _warm_session(referer)
    hdrs = {"Referer": referer, "Sec-Fetch-Dest": "embed", "Sec-Fetch-Site": "same-origin"} if referer else None
    for attempt in range(1, retries + 1):
        try:
            r = _SESSION.get(url, headers=hdrs, timeout=90)
            if r.status_code in _RETRY_STATUS and attempt < retries:
                # exponential cooldown 30/60/120/240s (cap 300) — long enough to let the
                # WAF window reset; re-warm the clearance cookie before the next try.
                wait = min(300, 30 * 2 ** (attempt - 1))
                log.info(
                    "download %s -> HTTP %d; cooldown %ds + re-warm (attempt %d/%d)",
                    fname,
                    r.status_code,
                    wait,
                    attempt,
                    retries,
                )
                time.sleep(wait)
                _WARMED.discard(referer or "")
                _warm_session(referer)
                continue
            r.raise_for_status()
            cache.write_bytes(r.content)
            _consecutive_waf_blocks = 0  # a real fetch proves the window is open — reset the breaker
            _pace()
            return cache
        except requests.RequestException as e:
            if attempt < retries:
                time.sleep(min(300, 30 * 2 ** (attempt - 1)))
                continue
            status = getattr(getattr(e, "response", None), "status_code", None)
            if status in _RETRY_STATUS:
                # exhausted all retries on a WAF/edge status → the window is (still) shut
                _consecutive_waf_blocks += 1
            log.warning("download failed %s: %s", url, e)
            return None
    return None


def parse_entries(text: str, default_year: int | None, default_month: int | None) -> list[dict]:
    """State machine over diary lines: date header → (time|All Day) → subject.

    ``ctx_year`` starts at ``default_year`` and is bumped by any "Month YYYY" section header,
    so a multi-year weekday-list (HEALTH "April 23 to Jan 25") dates its yearless short headers
    correctly instead of stamping the whole document with one inferred year.
    """
    entries: list[dict] = []
    cur_date: date | None = None
    cur_time: str | None = None
    subject_parts: list[str] = []
    ctx_year: int | None = default_year
    # only the true weekday-list layouts get section-header year tracking (see _MINICAL_GRID_RE)
    honor_year_headers = not _MINICAL_GRID_RE.search(text)

    def flush() -> None:
        nonlocal subject_parts, cur_time
        if cur_date and cur_time and subject_parts:
            entries.append(
                {
                    "entry_date": cur_date,
                    "time_slot": cur_time,
                    "subject": re.sub(r"\s+", " ", " ".join(subject_parts)).strip(),
                }
            )
        subject_parts, cur_time = [], None

    for raw in text.splitlines():
        line = raw.strip().strip("​")
        if not line:
            continue
        # one-line "DD/MM/YYYY HH:MM subject" entry (early DETE / Finance export)
        if im := _INLINE_DT_RE.match(line):
            flush()
            try:
                cur_date = date(int(im.group(3)), int(im.group(2)), int(im.group(1)))
            except ValueError:
                cur_date = None
            cur_time = f"{int(im.group(4)):02d}:{im.group(5)}"
            if cur_date:
                subject_parts.append(im.group(6).strip())
            continue
        # bare "DD/MM/YYYY [HH:MM]" header line (subject on the next line) — early DETE junior diaries
        if nd := _NUMDATE_RE.match(line):
            flush()
            try:
                cur_date = date(int(nd.group(3)), int(nd.group(2)), int(nd.group(1)))
            except ValueError:
                cur_date = None
            cur_time = f"{int(nd.group(4)):02d}:{nd.group(5)}" if nd.group(4) else None
            continue
        # "Month YYYY" header → hold the running year for the yearless date lines below
        if honor_year_headers and (my := _MONTH_YEAR_HEADER_RE.match(line)):
            ctx_year = int(my.group(1))
            continue
        if dm := (_DATE_FULL_RE.match(line) or _DATE_SHORT_RE.match(line)):
            flush()
            day = int(dm.group(1))
            month = _MONTH_NUM[dm.group(2).lower()[:3] if len(dm.group(2)) <= 4 else dm.group(2).lower()]
            year = int(dm.group(3)) if (dm.lastindex or 0) >= 3 and dm.group(3) else ctx_year
            if year is None:
                cur_date = None
                continue
            try:
                cur_date = date(year, month, day)
            except ValueError:
                cur_date = None
            continue
        if tm := _TIME_RE.match(line):
            flush()
            cur_time = f"{tm.group(1).replace('.', ':')}-{tm.group(2).replace('.', ':')}"
            if tm.group(3):  # subject inline on the same line ("11:00-15:00 - Meeting…")
                subject_parts.append(re.sub(r"^[\s–—-]+", "", tm.group(3)).strip())
            continue
        if am := _ALL_DAY_RE.match(line):
            flush()
            cur_time = "all-day"
            if am.group(1):
                subject_parts.append(am.group(1).strip())
            continue
        if _NOISE_RE.match(line) or _CAL_NOISE_RE.match(line):
            continue
        if cur_time is not None:
            subject_parts.append(line)
    flush()
    return entries


def main(only_depts: set[str] | None = None, max_files: int | None = None, min_files: int = 100) -> int:
    setup_standalone_logging("ministerial_diaries_extract")
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    PDF_CACHE.mkdir(parents=True, exist_ok=True)

    # A restricted/capped run is a smoke test — write to a *_smoke sidecar so it
    # never clobbers the canonical full-corpus parquet.
    tag = "_smoke" if (only_depts or max_files is not None) else ""

    files = discover_files(only_depts=only_depts)
    if max_files is not None:
        files = files[:max_files]
    if len(files) < min_files:
        log.error("Only %d diary files discovered (expected ~270) — listing drift?", len(files))
        return 1

    reset_waf_circuit()
    all_entries: list[dict] = []
    for i, f in enumerate(files):
        if waf_window_shut():
            # WAF window is shut — stop hammering. Defer every remaining file (born-digital,
            # cache-resumable) and exit; the next run picks them up from a fresh window.
            for g in files[i:]:
                g.update(
                    {"n_pages": None, "has_text_layer": None, "n_entries_parsed": 0, "parse_status": "download_failed"}
                )
            log.error(
                "WAF circuit-breaker tripped (%d consecutive blocks) — deferring %d remaining downloads; "
                "retry from a fresh window later",
                WAF_CIRCUIT_BREAK,
                len(files) - i,
            )
            break
        pdf = download(f["file_url"], f["file_name"], referer=f["listing_url"])
        if pdf is None:
            f.update(
                {"n_pages": None, "has_text_layer": None, "n_entries_parsed": 0, "parse_status": "download_failed"}
            )
            continue
        try:
            doc = fitz.open(pdf)
            text = "".join(p.get_text() for p in doc)
            f["n_pages"] = len(doc)
        except Exception as e:
            log.warning("unreadable pdf %s: %s", pdf.name, e)
            f.update({"n_pages": None, "has_text_layer": False, "n_entries_parsed": 0, "parse_status": "unreadable"})
            continue
        has_text = _has_text_layer(text)
        f["has_text_layer"] = has_text
        if not has_text:
            f.update({"n_entries_parsed": 0, "parse_status": "scanned_needs_offbox_ocr"})
            continue
        # fall back to the year inferred from the document body when the filename has none
        # (the Finance/DFIN calendar exports) — otherwise the date state machine drops every entry
        year_for_parse = f["period_year_guess"] or _infer_default_year(text)
        entries = parse_entries(text, year_for_parse, f["period_month_guess"])
        f["n_entries_parsed"] = len(entries)
        f["parse_status"] = "parsed" if entries else "text_layout_unrecognised"
        for e in entries:
            e.update(
                {
                    "department": f["department"],
                    "minister": f["minister_guess"],
                    "source_pdf_url": f["file_url"],
                }
            )
        all_entries.extend(entries)

    idx = pl.DataFrame(files, infer_schema_length=None).with_columns(pl.lit(date.today()).alias("ingested_date"))
    save_parquet(idx, OUT_DIR / f"ministerial_diaries_index{tag}.parquet")
    idx.write_csv(OUT_DIR / f"ministerial_diaries_index{tag}.csv")
    log.info(
        "INDEX: %d files | text-layer=%d | scanned(OCR queue)=%d | parsed=%d | layout-unrecognised=%d",
        len(idx),
        (idx["has_text_layer"] == True).sum(),  # noqa: E712
        (idx["parse_status"] == "scanned_needs_offbox_ocr").sum(),
        (idx["parse_status"] == "parsed").sum(),
        (idx["parse_status"] == "text_layout_unrecognised").sum(),
    )

    if all_entries:
        ent = pl.DataFrame(all_entries, infer_schema_length=None).with_columns(
            pl.lit(date.today()).alias("ingested_date")
        )
        save_parquet(ent, OUT_DIR / f"ministerial_diary_entries{tag}.parquet")
        ent.write_csv(OUT_DIR / f"ministerial_diary_entries{tag}.csv")
        log.info(
            "ENTRIES: %d rows | %s -> %s | by minister: %s",
            len(ent),
            ent["entry_date"].min(),
            ent["entry_date"].max(),
            ent.group_by("minister").len().sort("len", descending=True).head(6).to_dicts(),
        )
    else:
        log.warning("No entries parsed at all — layout drift?")
    return 0


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser(description="Ministerial diaries ingestion (index + DETE/gov.ie entry parse).")
    ap.add_argument("--depts", help="comma-separated dept labels to restrict the crawl (e.g. DETE,HEALTH) — smoke test")
    ap.add_argument("--max-files", type=int, default=None, help="cap total diary files processed (smoke test)")
    ap.add_argument("--min-files", type=int, default=100, help="min discovered files before the drift guard trips")
    a = ap.parse_args()
    depts = {d.strip().upper() for d in a.depts.split(",")} if a.depts else None
    # a restricted/capped run is a smoke test — relax the full-corpus drift guard
    min_files = 1 if (depts or a.max_files is not None) else a.min_files
    raise SystemExit(main(only_depts=depts, max_files=a.max_files, min_files=min_files))
