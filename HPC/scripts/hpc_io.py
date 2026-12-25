"""Bounded OSS requests, result reporting, and output-prefix validation.

Verified against oss2 2.19.1: object APIs have no internal retry; iterators do.
Transfer callbacks count SDK-consumed bytes, not server-side persistence.
"""

import errno
import json
import logging
import os
import shutil
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Iterable, Iterator
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from itertools import chain, islice
from pathlib import Path

import hpc_runtime as runtime
import oss2
import requests
from urllib3.exceptions import TimeoutError as HttpTimeoutError

logger = logging.getLogger(__name__)
_thread_local = threading.local()
_OSS_ENVIRONMENT = (
    "OSS_BUCKET_NAME", "OSS_ENDPOINT_URL", "ALIBABA_CLOUD_ACCESS_KEY_ID",
    "ALIBABA_CLOUD_ACCESS_KEY_SECRET", "ALIBABA_CLOUD_SECURITY_TOKEN",
)
_DISK_RESERVE_BYTES = 1024 * 2**20


class HpcTimeout(TimeoutError):
    """An external IO operation exhausted its bounded attempts."""


def valid_path(path: str) -> bool:
    return (bool(path) and all(part not in {"", ".", ".."} for part in path.split("/"))
            and "\\" not in path and "\x00" not in path)


def validate_output(prefix: str, protected: tuple[str, ...]) -> None:
    """Validate the deletion boundary; the submitter must also guarantee ownership."""
    if not valid_path(prefix) or "/" not in prefix:
        raise ValueError("output must be a task-private directory, not a top-level prefix")
    if any(key == prefix or key.startswith(prefix + "/") for key in protected):
        raise ValueError("output prefix must not contain inputs or the manifest")


def _reassemble_security_token() -> None:
    """Join OSS_TOKEN_0..n when the INSTANT environment splits the STS token."""
    if os.environ.get("ALIBABA_CLOUD_SECURITY_TOKEN"):
        return
    parts = []
    while f"OSS_TOKEN_{len(parts)}" in os.environ:
        parts.append(os.environ[f"OSS_TOKEN_{len(parts)}"])
    if parts:
        os.environ["ALIBABA_CLOUD_SECURITY_TOKEN"] = "".join(parts)


def missing_oss_environment() -> list[str]:
    _reassemble_security_token()
    return [name for name in _OSS_ENVIRONMENT if not os.environ.get(name)]


def bucket() -> oss2.Bucket:
    if not hasattr(_thread_local, "bucket"):
        _reassemble_security_token()
        auth = oss2.StsAuth(os.environ["ALIBABA_CLOUD_ACCESS_KEY_ID"],
                            os.environ["ALIBABA_CLOUD_ACCESS_KEY_SECRET"],
                            os.environ["ALIBABA_CLOUD_SECURITY_TOKEN"])
        # oss2 passes this public parameter straight to requests.Session.request.
        _thread_local.bucket = oss2.Bucket(
            auth, os.environ["OSS_ENDPOINT_URL"], os.environ["OSS_BUCKET_NAME"],
            connect_timeout=(min(5, runtime.timeouts.request), runtime.timeouts.transfer))
    return _thread_local.bucket


def _is_timeout(exc: BaseException) -> bool:
    if isinstance(exc, (TimeoutError, requests.Timeout, HttpTimeoutError)):
        return True
    if isinstance(exc, oss2.exceptions.RequestError):
        return _is_timeout(exc.exception)
    return any(_is_timeout(arg) for arg in exc.args if isinstance(arg, BaseException))


def oss_request(operation: Callable, *args, deadline: float | None = None,
                target: str | None = None, **kwargs):
    """Retry a single replayable request at most three times, with bounded progress."""
    name = operation.__name__
    if target is None:
        target = args[0] if args and isinstance(args[0], str) else kwargs.get("prefix")
    transfer = name in {"get_object_to_file", "put_object_from_file"}
    limit = runtime.timeouts.transfer if transfer else runtime.timeouts.request
    for attempt in range(3):
        if deadline is not None and time.monotonic() >= deadline:
            raise HpcTimeout(f"{name} exhausted its reporting budget for {target!r}")
        token = uuid.uuid4().hex
        runtime.emit("request_start", token=token, name=name, limit=limit,
                     target=target, attempt=attempt + 1, bytes=0)
        last_count, last_sent = 0, 0.0

        def progress(consumed: int, _total: int | None, *, request_token: str = token) -> None:
            nonlocal last_count, last_sent
            now = time.monotonic()
            if consumed > last_count and now - last_sent >= 0.25:
                runtime.emit("request_progress", progress=True, token=request_token, bytes=consumed)
                last_count, last_sent = consumed, now

        try:
            if transfer:
                result = operation(*args, progress_callback=progress, **kwargs)
                if name == "get_object_to_file":
                    result.close()
                return result
            return operation(*args, **kwargs)
        except (oss2.exceptions.OssError, requests.RequestException) as exc:
            retryable = isinstance(exc, (oss2.exceptions.RequestError,
                                        oss2.exceptions.InconsistentError,
                                        requests.RequestException)) or exc.status in (408, 429) or exc.status >= 500
            will_retry = retryable and attempt < 2
            cause = exc.exception if isinstance(exc, oss2.exceptions.RequestError) else exc
            logger.log(logging.WARNING if will_retry else logging.ERROR,
                       "OSS request failed operation=%s target=%r attempt=%s retry=%s "
                       "error=%s status=%s oss_code=%s request_id=%s",
                       name, target, attempt + 1, will_retry, type(cause).__name__,
                       getattr(exc, "status", None), getattr(exc, "code", None),
                       getattr(exc, "request_id", None))
            if not will_retry:
                if retryable and _is_timeout(exc):
                    raise HpcTimeout(f"{name} timed out after three attempts for {target!r}") from exc
                raise
        finally:
            runtime.emit("request_end", token=token)
        delay = 0.5 * 2**attempt
        if deadline is not None:
            delay = min(delay, max(0, deadline - time.monotonic()))
        time.sleep(delay)


# ---------------------------------------------------------------------------
# Input inspection and local downloads
# ---------------------------------------------------------------------------

def stat_object(key: str) -> dict:
    try:
        result = oss_request(bucket().head_object, key)
    except oss2.exceptions.NotFound:
        raise FileNotFoundError(f"OSS object not found: oss://{os.environ['OSS_BUCKET_NAME']}/{key}") from None
    if result.content_length is None or result.etag is None:
        raise OSError(f"OSS HEAD response lacks size or ETag for {key!r}, request_id={result.request_id}")
    return {"key": key, "size": result.content_length, "etag": result.etag}


def prepare_work_directory(prefix: str, download_bytes: int) -> Path:
    """Create a private job directory after checking space for input and scratch files."""
    parent = Path(os.environ.get("WORK_ROOT", "/tmp")).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    free = shutil.disk_usage(parent).free
    needed = download_bytes + _DISK_RESERVE_BYTES
    if free < needed:
        raise OSError(errno.ENOSPC, f"{parent} has {free / 2**20:.0f}MiB free but needs "
                                    f"{needed / 2**20:.0f}MiB; increase the job system disk size")
    return Path(tempfile.mkdtemp(dir=parent, prefix=prefix))


def download_object(meta: dict, destination: Path, work_dir: Path) -> int:
    """Stream a pinned object to a temporary file, validate, then replace the destination."""
    fd, temporary = tempfile.mkstemp(dir=work_dir)
    os.close(fd)
    tmp = Path(temporary)
    key = meta["key"]
    try:
        result = oss_request(bucket().get_object_to_file, key, str(tmp),
                             headers={"If-Match": f'"{meta["etag"]}"'})
        size = tmp.stat().st_size
        if size != meta["size"] or result.etag != meta["etag"]:
            raise OSError(f"Source changed during download: {key}")
        os.replace(tmp, destination)
        return size
    finally:
        tmp.unlink(missing_ok=True)


def objects(prefix: str) -> Iterator:
    """One bounded request per page; no SDK iterator retry layer or full-data load."""
    continuation = ""
    while True:
        page = oss_request(bucket().list_objects_v2, prefix=prefix.rstrip("/") + "/",
                           continuation_token=continuation, max_keys=1000)
        yield from page.object_list
        if not page.is_truncated:
            return
        continuation = page.next_continuation_token


# ---------------------------------------------------------------------------
# Output publication and prefix cleanup
# ---------------------------------------------------------------------------

def _raise_walk_error(exc: OSError) -> None:
    raise exc


def local_files(source: Path) -> Iterator[Path]:
    for directory, _, filenames in os.walk(source, onerror=_raise_walk_error):
        for filename in filenames:
            yield Path(directory) / filename


def publish_directory(source: Path, prefix: str, workers: int, *, clear_existing: bool) -> tuple[int, int]:
    """Register a task-private output only after finding a local file to publish."""
    files = local_files(source)
    first = next(files, None)
    if first is None:
        raise FileNotFoundError(f"No output files to publish under {source}")
    runtime.allow_output_cleanup(prefix)
    if clear_existing:
        clear_prefix(prefix)
    return upload_files(source, chain((first,), files), prefix, workers)


def upload_files(source: Path, files: Iterable[Path], prefix: str, workers: int) -> tuple[int, int]:
    """Bound queued PUTs and cancel outstanding work when an upload or traversal fails."""
    def upload_one(path: Path) -> int:
        key = f"{prefix}/{path.relative_to(source).as_posix()}"
        size = path.stat().st_size
        oss_request(bucket().put_object_from_file, key, str(path))
        return size

    paths = iter(files)
    file_count = total_size = 0
    pending = set()
    with ThreadPoolExecutor(max_workers=workers) as executor:
        try:
            for path in islice(paths, workers * 2):
                pending.add(executor.submit(upload_one, path))
            while pending:
                done, pending = wait(pending, return_when=FIRST_COMPLETED)
                for future in done:
                    total_size += future.result()
                file_count += len(done)
                for path in islice(paths, len(done)):
                    pending.add(executor.submit(upload_one, path))
        finally:
            for future in pending:
                future.cancel()
    return file_count, total_size


def clear_prefix(prefix: str) -> None:
    if not valid_path(prefix) or "/" not in prefix:
        raise ValueError("refusing to delete a top-level or invalid prefix")
    target = prefix + "/"
    deleted = 0
    logger.info("OSS prefix cleanup started prefix=%r", target)
    while True:
        page = oss_request(bucket().list_objects_v2, prefix=target, max_keys=1000)
        keys = [obj.key for obj in page.object_list]
        if not keys:
            if page.is_truncated:
                raise OSError(f"OSS prefix {target!r}: listing was empty but truncated, "
                              f"request_id={page.request_id}")
            logger.info("OSS prefix cleanup verified empty prefix=%r deleted=%s", target, deleted)
            return
        result = oss_request(bucket().batch_delete_objects, keys, target=target)
        missing = set(keys).difference(result.deleted_keys)
        if missing:
            raise RuntimeError(f"OSS prefix {target!r}: deletion unconfirmed for {len(missing)} "
                               f"of {len(keys)} objects, including {min(missing)!r}, "
                               f"request_id={result.request_id}")
        deleted += len(keys)


# ---------------------------------------------------------------------------
# Terminal manifest and optional backend notification
# ---------------------------------------------------------------------------

def callback_body(manifest: dict, kind: str) -> dict:
    fields = ["is_success", "error_type", "error_message", "attempt_id"]
    if kind == "preview":
        fields += ["file_id", "mode", "image_path"]
    else:
        fields += ["run_id"]
        if kind != "clustering":
            fields += ["output_size"]
    body = {field: manifest.get(field) for field in fields}
    if kind in {"algorithm", "conversion"}:
        body["out_path"] = manifest["output_path"] + "/" if manifest["is_success"] else None
    return body


def _notify_callback(variable: str, body: dict) -> None:
    url = os.environ.get(variable)
    if not url:
        return
    with runtime.phase("callback", target=variable):
        deadline = time.monotonic() + runtime.timeouts.callback
        for attempt in range(2):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                with requests.post(url, json=body,
                                   headers={"Content-Type": "application/json",
                                            "X-FC-Token": os.environ.get("CALLBACK_TOKEN", "")},
                                   timeout=(min(3, remaining), min(10, remaining)),
                                   stream=True, allow_redirects=False) as response:
                    if response.status_code == 200:
                        logger.info("HPC callback delivered attempt_id=%s", body.get("attempt_id"))
                        return
                    logger.warning("HPC callback rejected variable=%s attempt=%s status=%s",
                                   variable, attempt + 1, response.status_code)
            except requests.RequestException as exc:
                logger.warning("HPC callback request failed variable=%s attempt=%s error=%s",
                               variable, attempt + 1, type(exc).__name__)
    logger.error("HPC callback not delivered variable=%s attempt_id=%s",
                 variable, body.get("attempt_id"))


def report_result(key: str, manifest: dict, kind: str, callback_variable: str,
                  *, skip: set[str] | None = None, committed: bool = False) -> bool:
    skip = skip or set()
    manifest = {**manifest, "attempt_id": os.environ["HPC_ATTEMPT_ID"],
                "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    job = {"kind": kind, "key": key, "manifest": manifest,
           "callback_variable": callback_variable}
    logger.info("HPC result task=%s attempt_id=%s manifest=%r success=%s error_type=%s",
                kind, manifest["attempt_id"], key, manifest["is_success"], manifest["error_type"])
    error = manifest["error_message"]
    if error and len(error) > 4096:
        # Keep the supervisor datagram bounded. The normal manifest retains the full error.
        job["manifest"] = {**manifest, "error_message": error[:4096] + "… (see worker log)"}
    runtime.emit("result", job=job)
    if "manifest" not in skip:
        try:
            with runtime.phase("manifest", target=key):
                result = oss_request(bucket().put_object, key, json.dumps(manifest, ensure_ascii=False),
                                     deadline=time.monotonic() + runtime.timeouts.manifest)
            committed = True
            runtime.emit("manifest_committed")
            logger.info("HPC manifest committed key=%r request_id=%s", key, result.request_id)
        except (oss2.exceptions.OssError, requests.RequestException, HpcTimeout) as exc:
            logger.error("HPC manifest unconfirmed key=%r attempt_id=%s error=%s",
                         key, manifest["attempt_id"], type(exc).__name__)
    if "callback" not in skip:
        _notify_callback(callback_variable, callback_body(manifest, kind))
    return committed
