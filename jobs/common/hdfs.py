"""Tiny WebHDFS client (no extra dependency): enough for the ingestion step."""
import os

import requests

WEBHDFS_URL = os.environ.get("WEBHDFS_URL", "http://namenode:9870/webhdfs/v1")
HDFS_USER = os.environ.get("HDFS_USER", "hadoop")
TIMEOUT = 60


def _url(path: str, op: str, **params) -> tuple[str, dict]:
    if not path.startswith("/"):
        raise ValueError(f"HDFS path must be absolute: {path}")
    return f"{WEBHDFS_URL}{path}", {"op": op, "user.name": HDFS_USER, **params}


def mkdirs(path: str) -> None:
    url, params = _url(path, "MKDIRS")
    requests.put(url, params=params, timeout=TIMEOUT).raise_for_status()


def put_file(local_path: str, hdfs_path: str, overwrite: bool = True) -> int:
    """Upload a local file. Two steps, as WebHDFS requires: the NameNode answers
    with a redirect to a DataNode, then the bytes go to that DataNode."""
    url, params = _url(hdfs_path, "CREATE", overwrite=str(overwrite).lower())
    first = requests.put(url, params=params, allow_redirects=False, timeout=TIMEOUT)
    if first.status_code != 307:
        first.raise_for_status()
        raise RuntimeError(f"Expected a redirect from the NameNode, got {first.status_code}")
    with open(local_path, "rb") as fh:
        second = requests.put(first.headers["Location"], data=fh, timeout=600)
    second.raise_for_status()
    return os.path.getsize(local_path)


def put_bytes(data: bytes, hdfs_path: str, overwrite: bool = True) -> int:
    url, params = _url(hdfs_path, "CREATE", overwrite=str(overwrite).lower())
    first = requests.put(url, params=params, allow_redirects=False, timeout=TIMEOUT)
    if first.status_code != 307:
        first.raise_for_status()
        raise RuntimeError(f"Expected a redirect from the NameNode, got {first.status_code}")
    requests.put(first.headers["Location"], data=data, timeout=TIMEOUT).raise_for_status()
    return len(data)


def list_dir(path: str) -> list[str]:
    url, params = _url(path, "LISTSTATUS")
    resp = requests.get(url, params=params, timeout=TIMEOUT)
    if resp.status_code == 404:
        return []
    resp.raise_for_status()
    return [f["pathSuffix"] for f in resp.json()["FileStatuses"]["FileStatus"]]


def delete(path: str, recursive: bool = True) -> None:
    url, params = _url(path, "DELETE", recursive=str(recursive).lower())
    requests.delete(url, params=params, timeout=TIMEOUT).raise_for_status()
