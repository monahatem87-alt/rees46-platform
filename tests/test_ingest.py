import gzip

import pytest
import requests

from jobs.common import hdfs
from jobs.ingest import events, fx


def test_count_rows_excludes_header(tmp_path):
    path = tmp_path / "part.csv.gz"
    with gzip.open(path, "wt") as fh:
        fh.write("event_time,event_type\n2019-10-01,view\n2019-10-01,cart\n")
    assert events.count_rows(str(path)) == 2


def test_landing_files_picks_only_that_day(tmp_path, monkeypatch):
    for day in ("2019-10-01", "2019-10-02"):
        folder = tmp_path / f"event_date={day}"
        folder.mkdir()
        (folder / "part-0.csv.gz").write_bytes(b"")
    monkeypatch.setattr(events, "LANDING_DIR", str(tmp_path))
    files = events.landing_files("2019-10-02")
    assert len(files) == 1 and "2019-10-02" in files[0]


def test_ingest_day_without_landing_file_fails_clearly(tmp_path, monkeypatch):
    monkeypatch.setattr(events, "LANDING_DIR", str(tmp_path))
    with pytest.raises(FileNotFoundError, match="rees46_prepare_landing"):
        events.ingest_day("2019-10-01")


def test_hdfs_paths_must_be_absolute():
    with pytest.raises(ValueError):
        hdfs.mkdirs("relative/path")


class _Resp:
    def __init__(self, payload, status=200):
        self._payload, self.status_code = payload, status

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}")

    def json(self):
        return self._payload


def test_fetch_rates_retries_then_succeeds(monkeypatch):
    calls = []

    def fake_get(url, params, timeout):
        calls.append(params)
        return _Resp({}, 503) if len(calls) < 3 else _Resp({"rates": {"EUR": 0.9}})

    monkeypatch.setattr(fx.requests, "get", fake_get)
    monkeypatch.setattr(fx.time, "sleep", lambda s: None)
    assert fx.fetch_rates("2019-10-01", "USD", "EUR")["rates"]["EUR"] == 0.9
    assert len(calls) == 3 and calls[0]["date"] == "2019-10-01"


def test_fetch_rates_gives_up_after_retries(monkeypatch):
    monkeypatch.setattr(fx.requests, "get", lambda *a, **k: _Resp({}, 500))
    monkeypatch.setattr(fx.time, "sleep", lambda s: None)
    with pytest.raises(RuntimeError, match="after 3 attempts"):
        fx.fetch_rates("2019-10-01", "USD", "EUR")
