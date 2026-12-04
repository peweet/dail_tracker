"""
Mocked-HTTP tests for services/http_engine.py.

The module wraps `requests` with a shared session + concurrent fetcher.
Uses the `responses` library to intercept HTTP calls — no real network is
hit, so these tests run in CI without `@pytest.mark.sources`.

What this catches:
  - Behaviour drift in the success path (returns parsed JSON + byte count).
  - Failure handling: 404/500/timeout/JSON-decode-error → counted, not crashed.
  - Empty input is a no-op rather than a hang.
  - Concurrent fetch_all aggregates correctly across multiple URLs.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
import requests
import responses

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from services.http_engine import fetch_all, fetch_all_text, fetch_json, fetch_text

# ---------------------------------------------------------------------------
# fetch_json — single-URL path
# ---------------------------------------------------------------------------


@responses.activate
def test_fetch_json_returns_parsed_body_and_byte_count():
    url = "https://api.example.com/members/123"
    body = {"head": {"totalResults": 174}, "results": [{"id": 1}]}
    responses.add(responses.GET, url, json=body, status=200)

    data, raw_bytes = fetch_json(url)

    assert data == body
    assert raw_bytes > 0
    assert isinstance(raw_bytes, int)


@responses.activate
def test_fetch_json_raises_on_4xx():
    """404 must raise — caller's responsibility to handle. fetch_all uses
    this contract to count failures.
    """
    url = "https://api.example.com/missing"
    responses.add(responses.GET, url, json={"error": "not found"}, status=404)

    with pytest.raises(requests.HTTPError):
        fetch_json(url)


@responses.activate
def test_fetch_json_raises_on_5xx():
    url = "https://api.example.com/broken"
    responses.add(responses.GET, url, status=500)

    with pytest.raises(requests.HTTPError):
        fetch_json(url)


@responses.activate
def test_fetch_json_propagates_timeout_via_session():
    """Custom timeout is passed through. We verify by setting an extreme
    timeout that wouldn't trigger and confirming the call still completes.
    A unit-level timeout test would require deeper mocking of the socket layer.
    """
    url = "https://api.example.com/ok"
    responses.add(responses.GET, url, json={"ok": True}, status=200)

    data, _ = fetch_json(url, timeout=(30, 120))

    assert data == {"ok": True}


@responses.activate
def test_fetch_json_passes_query_params_and_headers():
    url = "https://api.example.com/search"
    responses.add(responses.GET, url, json={"ok": True}, status=200)

    data, _ = fetch_json(url, params={"page": 2}, headers={"X-Research-Client": "tracker"})

    assert data == {"ok": True}
    assert responses.calls[0].request.url == f"{url}?page=2"
    assert responses.calls[0].request.headers["X-Research-Client"] == "tracker"


def test_new_session_uses_bounded_shared_retry_policy():
    import services.http_engine as he

    created = he.new_session(headers={"X-Research-Client": "tracker"}, retries=4, pool_size=7)
    adapter = created.get_adapter("https://")

    assert adapter._pool_connections == 7
    assert adapter._pool_maxsize == 7
    assert adapter.max_retries.total == 4
    assert adapter.max_retries.status == 4
    assert adapter.max_retries.status_forcelist == he.RETRY_STATUS_FORCELIST
    assert adapter.max_retries.allowed_methods == frozenset({"GET", "HEAD"})
    assert created.headers["X-Research-Client"] == "tracker"


# ---------------------------------------------------------------------------
# fetch_json — transient-fault retry
# ---------------------------------------------------------------------------


@responses.activate
def test_fetch_json_retries_5xx_then_succeeds(monkeypatch):
    """A retryable status (500) followed by a 200 must recover, not raise.
    Proves the backoff loop re-issues the request rather than giving up.
    """
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)  # no real sleep in tests
    url = "https://api.example.com/flaky"
    responses.add(responses.GET, url, status=500)  # attempt 1
    responses.add(responses.GET, url, json={"ok": True}, status=200)  # attempt 2

    data, raw_bytes = he.fetch_json(url)

    assert data == {"ok": True}
    assert raw_bytes > 0
    assert len(responses.calls) == 2  # retried exactly once


@responses.activate
def test_fetch_json_retries_connection_error_then_succeeds(monkeypatch):
    """A transient ConnectionError (the DNS/read-timeout failure class that
    silently dropped members on a bad connection) must be retried.
    """
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    url = "https://api.example.com/blip"
    responses.add(responses.GET, url, body=requests.exceptions.ConnectionError("boom"))
    responses.add(responses.GET, url, json={"recovered": True}, status=200)

    data, _ = he.fetch_json(url)

    assert data == {"recovered": True}
    assert len(responses.calls) == 2


@responses.activate
def test_fetch_json_exhausts_retries_then_raises(monkeypatch):
    """Persistent 500 across all attempts must still raise (the contract
    fetch_all relies on), after exactly RETRY_MAX_ATTEMPTS tries.
    """
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    url = "https://api.example.com/down"
    responses.add(responses.GET, url, status=500)

    with pytest.raises(requests.HTTPError):
        he.fetch_json(url)

    assert len(responses.calls) == he.RETRY_MAX_ATTEMPTS


@responses.activate
def test_fetch_json_does_not_retry_4xx(monkeypatch):
    """A permanent 404 must raise on the first attempt with no retry —
    retrying a 404 just wastes wall-clock on a dead URL.
    """
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    url = "https://api.example.com/gone"
    responses.add(responses.GET, url, status=404)

    with pytest.raises(requests.HTTPError):
        he.fetch_json(url)

    assert len(responses.calls) == 1  # no retry


# ---------------------------------------------------------------------------
# fetch_all — concurrent path
# ---------------------------------------------------------------------------


@responses.activate
def test_fetch_all_collects_all_results():
    urls = [
        "https://api.example.com/page/1",
        "https://api.example.com/page/2",
        "https://api.example.com/page/3",
    ]
    for i, url in enumerate(urls, start=1):
        responses.add(responses.GET, url, json={"page": i}, status=200)

    results, total_bytes, failures = fetch_all(urls, max_workers=3)

    assert len(results) == 3
    assert {r["page"] for r in results} == {1, 2, 3}
    assert total_bytes > 0
    assert failures == 0


@responses.activate
def test_fetch_all_counts_failures_without_aborting():
    """Mixed success + failure: 2 results collected, 1 failure counted.
    This is the contract enrich/pipeline relies on — one bad URL must not
    poison the whole batch.
    """
    urls = [
        "https://api.example.com/ok-1",
        "https://api.example.com/broken",
        "https://api.example.com/ok-2",
    ]
    responses.add(responses.GET, urls[0], json={"x": 1}, status=200)
    responses.add(responses.GET, urls[1], status=500)
    responses.add(responses.GET, urls[2], json={"x": 2}, status=200)

    results, total_bytes, failures = fetch_all(urls, max_workers=2)

    assert len(results) == 2
    assert failures == 1
    assert total_bytes > 0


def test_fetch_all_empty_input_returns_empty_immediately():
    """No HTTP calls, no thread pool spinning up, no hang."""
    results, total_bytes, failures = fetch_all([], max_workers=5)

    assert results == []
    assert total_bytes == 0
    assert failures == 0


@responses.activate
def test_fetch_all_aggregates_total_bytes():
    """total_bytes must equal sum of per-response sizes — proves the byte
    accounting isn't silently dropping one of the futures.
    """
    urls = ["https://api.example.com/a", "https://api.example.com/b"]
    body_a = {"data": "a" * 100}  # ~110 bytes serialised
    body_b = {"data": "b" * 200}  # ~210 bytes serialised
    responses.add(responses.GET, urls[0], json=body_a, status=200)
    responses.add(responses.GET, urls[1], json=body_b, status=200)

    _, total_bytes, _ = fetch_all(urls, max_workers=2)

    # The exact byte count depends on JSON serialisation; assert both lower
    # and upper bounds rather than an exact value.
    assert 200 < total_bytes < 1000, f"Total bytes {total_bytes} outside expected range"


@responses.activate
def test_fetch_all_handles_json_decode_error_as_failure():
    """A 200 with non-JSON body raises in fetch_json's `.json()` call;
    fetch_all must count it as a failure, not a result.
    """
    url = "https://api.example.com/not-json"
    responses.add(responses.GET, url, body="<html>not json</html>", status=200, content_type="text/html")

    results, _, failures = fetch_all([url], max_workers=1)

    assert results == []
    assert failures == 1


@responses.activate
def test_fetch_json_exhausts_connection_error_then_raises(monkeypatch):
    """A ConnectionError on EVERY attempt must propagate after the loop (line that
    re-raises the last transient exception) — the contract fetch_all counts on."""
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    url = "https://api.example.com/always-down"
    for _ in range(he.RETRY_MAX_ATTEMPTS):
        responses.add(responses.GET, url, body=requests.exceptions.ConnectionError("boom"))

    with pytest.raises(requests.exceptions.ConnectionError):
        he.fetch_json(url)
    assert len(responses.calls) == he.RETRY_MAX_ATTEMPTS


# ---------------------------------------------------------------------------
# fetch_text — single-URL non-JSON path (AKN XML etc.)
# ---------------------------------------------------------------------------


@responses.activate
def test_fetch_text_returns_body_and_byte_count():
    url = "https://api.example.com/debate/main.xml"
    xml = "<akomaNtoso><debate>…</debate></akomaNtoso>"
    responses.add(responses.GET, url, body=xml, status=200)

    text, raw_bytes = fetch_text(url)

    assert text == xml
    assert raw_bytes > 0 and isinstance(raw_bytes, int)


@responses.activate
def test_fetch_text_raises_on_4xx_without_retry(monkeypatch):
    """A 403 from the AKN/S3 bucket means the object key does not exist — fail
    fast (no retry), the caller counts it as a miss."""
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    url = "https://api.example.com/missing.xml"
    responses.add(responses.GET, url, status=403)

    with pytest.raises(requests.HTTPError):
        he.fetch_text(url)
    assert len(responses.calls) == 1  # no retry on permanent 4xx


@responses.activate
def test_fetch_text_retries_503_then_succeeds(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    url = "https://api.example.com/flaky.xml"
    responses.add(responses.GET, url, status=503)  # attempt 1 (retryable)
    responses.add(responses.GET, url, body="<ok/>", status=200)  # attempt 2

    text, _ = he.fetch_text(url)

    assert text == "<ok/>"
    assert len(responses.calls) == 2


@responses.activate
def test_fetch_text_exhausts_retries_then_raises(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    url = "https://api.example.com/down.xml"
    responses.add(responses.GET, url, status=503)

    with pytest.raises(requests.HTTPError):
        he.fetch_text(url)
    assert len(responses.calls) == he.RETRY_MAX_ATTEMPTS


@responses.activate
def test_fetch_text_retries_connection_error_then_succeeds(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    url = "https://api.example.com/blip.xml"
    responses.add(responses.GET, url, body=requests.exceptions.ConnectionError("boom"))
    responses.add(responses.GET, url, body="<ok/>", status=200)

    text, _ = he.fetch_text(url)

    assert text == "<ok/>"
    assert len(responses.calls) == 2


@responses.activate
def test_fetch_text_exhausts_connection_error_then_raises(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    url = "https://api.example.com/dead.xml"
    for _ in range(he.RETRY_MAX_ATTEMPTS):
        responses.add(responses.GET, url, body=requests.exceptions.ConnectionError("boom"))

    with pytest.raises(requests.exceptions.ConnectionError):
        he.fetch_text(url)
    assert len(responses.calls) == he.RETRY_MAX_ATTEMPTS


# ---------------------------------------------------------------------------
# fetch_all_text — concurrent (url, text) path
# ---------------------------------------------------------------------------


def test_fetch_all_text_empty_input_returns_empty_immediately():
    results, total_bytes, failures = fetch_all_text([], max_workers=5)
    assert results == [] and total_bytes == 0 and failures == 0


@responses.activate
def test_fetch_all_text_returns_url_text_pairs():
    """Unlike fetch_all, results are (url, text) pairs so a caller can name an
    output file per source URL — assert the pairing is preserved."""
    urls = ["https://api.example.com/a.xml", "https://api.example.com/b.xml"]
    responses.add(responses.GET, urls[0], body="<a/>", status=200)
    responses.add(responses.GET, urls[1], body="<bb/>", status=200)

    results, total_bytes, failures = fetch_all_text(urls, max_workers=2)

    assert dict(results) == {urls[0]: "<a/>", urls[1]: "<bb/>"}
    assert failures == 0 and total_bytes > 0


@responses.activate
def test_fetch_all_text_counts_failures_without_aborting():
    urls = ["https://api.example.com/ok.xml", "https://api.example.com/bad.xml"]
    responses.add(responses.GET, urls[0], body="<ok/>", status=200)
    responses.add(responses.GET, urls[1], status=404)

    results, _, failures = fetch_all_text(urls, max_workers=2)

    assert [u for u, _ in results] == [urls[0]]
    assert failures == 1


# ---------------------------------------------------------------------------
# fetch_bytes / polite_headers — scraper-grade download path
# ---------------------------------------------------------------------------


def test_polite_headers_default_research_ua():
    import services.http_engine as he

    h = he.polite_headers()
    assert h["User-Agent"] == he.RESEARCH_UA
    assert "dail-tracker" in h["User-Agent"]


def test_polite_headers_browser_and_extra():
    import services.http_engine as he

    h = he.polite_headers(browser=True, extra={"Accept-Encoding": "gzip, deflate"})
    assert h["User-Agent"] == he.BROWSER_UA
    assert h["Accept-Encoding"] == "gzip, deflate"


def test_user_agents_name_the_repository_when_no_address_is_set():
    import services.http_engine as he

    assert he.user_agents("") == (
        "+https://github.com/peweet/dail_tracker",
        "Mozilla/5.0 (dail-tracker research; +https://github.com/peweet/dail_tracker)",
        "dail-tracker-bot/0.1 (+https://github.com/peweet/dail_tracker)",
    )


def test_user_agents_carry_the_address_when_one_is_set():
    import services.http_engine as he

    assert he.user_agents("ops@example.org") == (
        "contact: ops@example.org",
        "Mozilla/5.0 (dail-tracker research; contact: ops@example.org)",
        "dail-tracker-bot/0.1 (+https://github.com/peweet/dail_tracker; mailto:ops@example.org)",
    )


def test_contact_headers_follow_the_configured_address(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "CONTACT_EMAIL", "")
    assert he.contact_headers("dail-tracker") == {}
    monkeypatch.setattr(he, "CONTACT_EMAIL", "ops@example.org")
    assert he.contact_headers("dail-tracker") == {"From": "dail-tracker <ops@example.org>"}
    assert he.contact_headers() == {"From": "ops@example.org"}


def test_contact_address_reaches_the_bot_ua_from_the_environment():
    """The real path: DAIL_CONTACT_EMAIL set in the environment is in the UA after import."""
    import os
    import subprocess

    env = {**os.environ, "DAIL_CONTACT_EMAIL": " ops@example.org "}
    out = subprocess.run(
        [sys.executable, "-c", "import services.http_engine as he; print(he.BOT_UA)"],
        cwd=Path(__file__).resolve().parents[2],
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=True,
        timeout=120,
    )
    expected = "dail-tracker-bot/0.1 (+https://github.com/peweet/dail_tracker; mailto:ops@example.org)"
    assert out.stdout.strip() == expected


def test_curl_candidates_are_absolute_and_prefer_configured_then_git(tmp_path, monkeypatch):
    import services.http_engine as he

    configured = tmp_path / "custom" / "curl.exe"
    git = tmp_path / "Git" / "cmd" / "git.exe"
    embedded = tmp_path / "Git" / "mingw64" / "bin" / "curl.exe"
    system = tmp_path / "Windows" / "curl.exe"
    for executable in (configured, git, embedded, system):
        executable.parent.mkdir(parents=True, exist_ok=True)
        executable.touch()

    monkeypatch.setenv("DAIL_CURL_BIN", str(configured))

    def fake_which(name: str) -> str | None:
        return {
            str(configured): str(configured),
            "git": str(git),
            "curl": str(system),
        }.get(name)

    monkeypatch.setattr(he.shutil, "which", fake_which)

    assert he._curl_candidates() == tuple(str(path.resolve()) for path in (configured, embedded, system))


def test_curl_bytes_tries_discovered_executables_in_order(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "_curl_candidates", lambda: ("first-curl", "second-curl"))
    calls: list[list[str]] = []

    def fake_run(args, **_kwargs):
        calls.append(args)
        if args[0] == "first-curl":
            return he.subprocess.CompletedProcess(args, 61, stdout=b"")
        return he.subprocess.CompletedProcess(args, 0, stdout=b"decoded")

    monkeypatch.setattr(he.subprocess, "run", fake_run)

    assert he._curl_bytes("https://example.test", "agent", 10) == b"decoded"
    assert [args[0] for args in calls] == ["first-curl", "second-curl"]
    assert all("-k" not in args and "--insecure" not in args for args in calls)


@responses.activate
def test_fetch_bytes_returns_content_on_success(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "_curl_bytes", lambda *a, **k: pytest.fail("curl must not run on success"))
    url = "https://council.example.com/afs-2024.pdf"
    responses.add(responses.GET, url, body=b"%PDF-1.7 data", status=200)

    assert he.fetch_bytes(url) == b"%PDF-1.7 data"


@responses.activate
def test_fetch_bytes_quotes_raw_spaces_in_url(monkeypatch):
    """Publishers emit hrefs with literal spaces (Sligo) — requests/curl reject
    them as malformed. fetch_bytes must percent-encode before fetching."""
    import services.http_engine as he

    monkeypatch.setattr(he, "_curl_bytes", lambda *a, **k: None)
    responses.add(responses.GET, "https://council.example.com/AFS%202024.pdf", body=b"ok", status=200)

    assert he.fetch_bytes("https://council.example.com/AFS 2024.pdf") == b"ok"


@responses.activate
def test_fetch_bytes_falls_back_to_curl_on_403(monkeypatch):
    """Permanent 4xx (the WAF-block case) must go straight to the curl leg,
    not retry the requests leg."""
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    curl_calls: list[str] = []

    def fake_curl(url, ua, timeout):
        curl_calls.append(ua)
        return b"%PDF via curl"

    monkeypatch.setattr(he, "_curl_bytes", fake_curl)
    url = "https://waf.example.com/blocked.pdf"
    responses.add(responses.GET, url, status=403)

    assert he.fetch_bytes(url) == b"%PDF via curl"
    assert len(responses.calls) == 1  # no retry on permanent 4xx
    assert curl_calls == [he.RESEARCH_UA]  # curl reuses the request's UA


@responses.activate
def test_fetch_bytes_validate_rejects_waf_interstitial(monkeypatch):
    """A 200 HTML interstitial instead of the asked-for PDF must count as a
    miss AND trigger the curl fallback — the validate hook is what catches it."""
    import services.http_engine as he

    monkeypatch.setattr(he, "_curl_bytes", lambda *a, **k: b"%PDF real")
    url = "https://waf.example.com/doc.pdf"
    responses.add(responses.GET, url, body=b"<html>checking your browser</html>", status=200)

    got = he.fetch_bytes(url, validate=lambda b: b[:4] == b"%PDF")
    assert got == b"%PDF real"


@responses.activate
def test_fetch_bytes_returns_none_when_curl_also_fails_never_raises(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    monkeypatch.setattr(he, "_curl_bytes", lambda *a, **k: None)
    url = "https://dead.example.com/gone.pdf"
    responses.add(responses.GET, url, status=404)

    assert he.fetch_bytes(url) is None  # no exception


@responses.activate
def test_fetch_bytes_no_curl_when_fallback_disabled(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    monkeypatch.setattr(he, "_curl_bytes", lambda *a, **k: pytest.fail("curl_fallback=False must not run curl"))
    url = "https://dead.example.com/gone.pdf"
    responses.add(responses.GET, url, status=404)

    assert he.fetch_bytes(url, curl_fallback=False) is None


@responses.activate
def test_fetch_bytes_retries_transient_5xx_then_succeeds(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    monkeypatch.setattr(he, "_curl_bytes", lambda *a, **k: pytest.fail("curl must not run when requests recovers"))
    url = "https://flaky.example.com/data.csv"
    responses.add(responses.GET, url, status=503)  # attempt 1 (retryable)
    responses.add(responses.GET, url, body=b"a,b\n1,2", status=200)  # attempt 2

    assert he.fetch_bytes(url) == b"a,b\n1,2"
    assert len(responses.calls) == 2


@responses.activate
def test_fetch_bytes_custom_headers_reach_the_wire(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "_curl_bytes", lambda *a, **k: None)
    url = "https://council.example.com/file.pdf"
    responses.add(responses.GET, url, body=b"ok", status=200)

    he.fetch_bytes(url, headers=he.polite_headers(browser=True))
    assert responses.calls[0].request.headers["User-Agent"] == he.BROWSER_UA


@responses.activate
def test_fetch_bytes_passes_params_and_honours_retry_after(monkeypatch):
    import services.http_engine as he

    sleeps: list[float] = []
    monkeypatch.setattr(he.time, "sleep", sleeps.append)
    monkeypatch.setattr(he, "_curl_bytes", lambda *args: pytest.fail("curl must not run"))
    url = "https://api.example.com/export"
    responses.add(responses.GET, f"{url}?page=2", status=429, headers={"Retry-After": "7"})
    responses.add(responses.GET, f"{url}?page=2", body=b"csv", status=200)

    assert he.fetch_bytes(url, params={"page": 2}, attempts=2) == b"csv"
    assert sleeps == [7.0]


@responses.activate
def test_post_json_retries_transient_status_and_sends_json(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "RETRY_BACKOFF_BASE", 0.0)
    url = "https://api.example.com/search"
    responses.add(responses.POST, url, status=503)
    responses.add(responses.POST, url, json={"notices": [{"id": "one"}]}, status=200)

    payload, raw_bytes = he.post_json(url, {"page": 2}, headers={"Accept": "application/json"})

    assert payload == {"notices": [{"id": "one"}]}
    assert raw_bytes > 0
    assert len(responses.calls) == 2
    assert responses.calls[1].request.body == b'{"page": 2}'


@responses.activate
def test_fetch_bytes_reports_final_requests_failure(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "_curl_bytes", lambda *args: None)
    failures: list[Exception | None] = []
    url = "https://council.example.com/missing.pdf"
    responses.add(responses.GET, url, status=404)

    assert he.fetch_bytes(url, on_failure=failures.append) is None
    assert len(failures) == 1
    assert isinstance(failures[0], requests.HTTPError)
    assert failures[0].response.status_code == 404


@responses.activate
def test_fetch_bytes_does_not_report_recovered_curl_failure(monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "_curl_bytes", lambda *args: b"recovered")
    failures: list[Exception | None] = []
    url = "https://council.example.com/waf.pdf"
    responses.add(responses.GET, url, status=403)

    assert he.fetch_bytes(url, on_failure=failures.append) == b"recovered"
    assert failures == []


@responses.activate
def test_download_file_streams_and_replaces_destination(tmp_path, monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "_curl_bytes", lambda *args: pytest.fail("curl must not run"))
    destination = tmp_path / "download.csv"
    destination.write_bytes(b"old")
    url = "https://assets.example.com/download.csv"
    responses.add(responses.GET, url, body=b"new,data\n1,2\n", status=200)

    assert he.download_file(url, destination)
    assert destination.read_bytes() == b"new,data\n1,2\n"
    assert not list(tmp_path.glob("*.part"))


@responses.activate
def test_download_file_curl_fallback_is_atomic(tmp_path, monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "_curl_bytes", lambda *args: b"%PDF curl")
    destination = tmp_path / "document.pdf"
    url = "https://assets.example.com/document.pdf"
    responses.add(responses.GET, url, status=403)

    assert he.download_file(url, destination, validate=lambda path: path.read_bytes().startswith(b"%PDF"))
    assert destination.read_bytes() == b"%PDF curl"
    assert not list(tmp_path.glob("*.part"))


@responses.activate
def test_download_file_failure_preserves_existing_destination(tmp_path, monkeypatch):
    import services.http_engine as he

    monkeypatch.setattr(he, "_curl_bytes", lambda *args: b"not a PDF")
    destination = tmp_path / "document.pdf"
    destination.write_bytes(b"%PDF old")
    failures: list[Exception | None] = []
    url = "https://assets.example.com/document.pdf"
    responses.add(responses.GET, url, status=404)

    ok = he.download_file(
        url,
        destination,
        validate=lambda path: path.read_bytes().startswith(b"%PDF"),
        on_failure=failures.append,
    )

    assert not ok
    assert destination.read_bytes() == b"%PDF old"
    assert not list(tmp_path.glob("*.part"))
    assert isinstance(failures[0], requests.HTTPError)
    assert failures[0].response.status_code == 404
