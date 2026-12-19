"""Lake application receipts and assignment-scoped streaming for a single durable step."""

import asyncio
import hashlib
import inspect
import json
import math
import re
import urllib.parse
import uuid
from collections.abc import Callable, Iterator, Mapping
from datetime import datetime
from typing import Any, Literal, Never, TypedDict, cast, overload

from ._http import AbortableRequest, HttpError
from ._runtime.context import CURRENT_STEP, Context, SyncContext
from ._runtime.errors import NonRetriableError, RetryAfterError

DEFAULT_LAKE_BASE_URL = "https://lake.ezghcloud.com"
_ARROW = "application/vnd.apache.arrow.stream"
_PART_BYTES = 8 << 20
_MAX_PARTS = 8192
_MAX_META = 2 << 20
_MAX_ROWS = (1 << 63) - 1
_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
_NAME = r"[a-z][a-z0-9_]{0,62}"
_OPAQUE = r"[A-Za-z0-9_-]{1,128}"
_DIGEST = r"[a-f0-9]{64}"


class LakeColumn(TypedDict):
    name: str
    type: str
    required: bool
    fieldId: int


class LakePart(TypedDict):
    ordinal: int
    rows: str
    bytes: str
    digest: str


class LakeReview(TypedDict):
    reviewId: str
    digest: str


class LakeAssignment(TypedDict):
    assignmentId: str
    workloadBotId: str
    inputs: list[str]
    schema: list[LakeColumn]
    maxBytes: str


class LakeSnapshot(TypedDict):
    tableId: str
    snapshotId: str


class LakeDelivery(TypedDict):
    deliveryId: str
    snapshots: list[LakeSnapshot]


class LakeDecision(LakeReview):
    decision: Literal["approve", "reject"]


class LakeAcknowledgement(TypedDict):
    deliveryId: str


class LakeSealed(TypedDict):
    artifactId: str
    digest: str


class _Scope(TypedDict):
    organizationId: str
    projectId: str
    pipelineId: str
    runId: str
    nodeId: str
    dispatchId: str
    epoch: int
    deadline: str


class LakeGateInput(_Scope):
    mode: Literal["gate"]
    review: LakeReview
    assignment: None
    delivery: None


class LakeTransformInput(_Scope):
    mode: Literal["transform"]
    review: None
    assignment: LakeAssignment
    delivery: None


class LakeAfterPublishInput(_Scope):
    mode: Literal["afterPublish"]
    review: None
    assignment: None
    delivery: LakeDelivery


type LakeInput = LakeGateInput | LakeTransformInput | LakeAfterPublishInput


class _Invalid(ValueError):
    def __init__(self) -> None:
        super().__init__("Invalid Lake scope, part or receipt")


def _invalid() -> Never:
    raise _Invalid()


def _text(value: object, pattern: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        _invalid()
    return value


def _int(value: object, minimum: int, maximum: int) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        _invalid()
    return value


def _count(value: object) -> str:
    s = _text(value, r"0|[1-9][0-9]{0,18}")
    if int(s) > _MAX_ROWS:
        _invalid()
    return s


def _obj(value: object, keys: str) -> dict[str, Any]:
    if not isinstance(value, dict) or set(value) != set(keys.split()):
        _invalid()
    return value


def _array(value: object, minimum: int, maximum: int) -> list[Any]:
    if not isinstance(value, list) or not minimum <= len(value) <= maximum:
        _invalid()
    return value


def _columns(value: object) -> list[LakeColumn]:
    result: list[LakeColumn] = []
    names: set[str] = set()
    fields: set[int] = set()
    for item in _array(value, 1, 128):
        col = _obj(item, "name type required fieldId")
        name = _text(col["name"], _NAME)
        field = _int(col["fieldId"], 0, 2147483647)
        if name in names or (field and field in fields) or type(col["required"]) is not bool:
            _invalid()
        kind = _text(
            col["type"], r"string|boolean|int|long|double|date|timestamptz|decimal\([1-9][0-9]?,(?:0|[1-9][0-9]?)\)"
        )
        if kind.startswith("decimal"):
            precision, scale = map(int, kind[8:-1].split(","))
            if not scale <= precision <= 38:
                _invalid()
        names.add(name)
        fields.add(field)
        result.append(LakeColumn(name=name, type=kind, required=col["required"], fieldId=field))
    return result


def parse_lake_input(value: object) -> LakeInput:
    """Validate and copy the application envelope. It contains no credentials."""
    v = _obj(
        value,
        "mode organizationId projectId pipelineId runId nodeId dispatchId epoch deadline review assignment delivery",
    )
    deadline = _text(v["deadline"], r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{3}Z")
    try:
        datetime.fromisoformat(deadline)
    except ValueError:
        raise _Invalid() from None
    scope = _Scope(
        organizationId=_text(v["organizationId"], _UUID),
        projectId=_text(v["projectId"], _UUID),
        pipelineId=_text(v["pipelineId"], r"lpl_[a-z0-9]{12}"),
        runId=_text(v["runId"], r"lpr_[a-z0-9]{12}"),
        nodeId=_text(v["nodeId"], _NAME),
        dispatchId=_text(v["dispatchId"], _UUID),
        epoch=_int(v["epoch"], 1, 2**53 - 1),
        deadline=deadline,
    )
    if v["mode"] == "gate" and v["assignment"] is None and v["delivery"] is None:
        r = _obj(v["review"], "reviewId digest")
        review = LakeReview(reviewId=_text(r["reviewId"], _OPAQUE), digest=_text(r["digest"], _DIGEST))
        return LakeGateInput(**scope, mode="gate", review=review, assignment=None, delivery=None)
    if v["mode"] == "transform" and v["review"] is None and v["delivery"] is None:
        a = _obj(v["assignment"], "assignmentId workloadBotId inputs schema maxBytes")
        inputs = [_text(i, _NAME) for i in _array(a["inputs"], 1, 32)]
        if len(set(inputs)) != len(inputs):
            _invalid()
        assignment = LakeAssignment(
            assignmentId=_text(a["assignmentId"], _OPAQUE),
            workloadBotId=_text(a["workloadBotId"], r"bot_[a-z0-9]{12}"),
            inputs=inputs,
            schema=_columns(a["schema"]),
            maxBytes=_text(a["maxBytes"], r"[1-9][0-9]{0,10}"),
        )
        return LakeTransformInput(**scope, mode="transform", review=None, assignment=assignment, delivery=None)
    if v["mode"] == "afterPublish" and v["review"] is None and v["assignment"] is None:
        d = _obj(v["delivery"], "deliveryId snapshots")
        snapshots: list[LakeSnapshot] = []
        for s in _array(d["snapshots"], 1, 4):
            snapshot = _obj(s, "tableId snapshotId")
            table = _text(snapshot["tableId"], r"ltb_[a-z0-9]{12}")
            n = _count(snapshot["snapshotId"])
            if n == "0" or any(i["tableId"] == table for i in snapshots):
                _invalid()
            snapshots.append(LakeSnapshot(tableId=table, snapshotId=n))
        delivery = LakeDelivery(deliveryId=_text(d["deliveryId"], _OPAQUE), snapshots=snapshots)
        return LakeAfterPublishInput(**scope, mode="afterPublish", review=None, assignment=None, delivery=delivery)
    _invalid()


def lake_matches_run(value: object, run_id: str) -> bool:
    """Check the Workflows run before using application privileges for a gate or delivery."""
    v = parse_lake_input(value)
    data = f"workflows.lake.pipeline.v1\0{v['projectId']}\0{v['dispatchId']}".encode()
    raw = bytearray(hashlib.sha256(data).digest())
    raw[6], raw[7], raw[8] = 0x80 | (raw[16] & 3), raw[17], 0x80 | (raw[8] & 63)
    return run_id == str(uuid.UUID(bytes=bytes(raw[:16])))


def decide_lake(value: object, decision: str) -> LakeDecision:
    """Bind an explicit approval or rejection to this review. Apply the app's policy first."""
    v = parse_lake_input(value)
    if v["mode"] != "gate" or decision not in ("approve", "reject"):
        _invalid()
    return LakeDecision(**v["review"], decision=cast(Literal["approve", "reject"], decision))


def acknowledge_lake(value: object) -> LakeAcknowledgement:
    """Acknowledge one successful external effect deduplicated by its delivery ID."""
    v = parse_lake_input(value)
    if v["mode"] != "afterPublish":
        _invalid()
    return LakeAcknowledgement(deliveryId=v["delivery"]["deliveryId"])


def _part(value: object, ordinal: int) -> LakePart:
    p = _obj(value, "ordinal bytes rows digest")
    size = _count(p["bytes"])
    rows = _count(p["rows"])
    if (
        not 0 < int(rows) <= 8 * int(size)
        or not 0 < int(size) <= _PART_BYTES
        or _int(p["ordinal"], 0, _MAX_PARTS - 1) != ordinal
    ):
        _invalid()
    return LakePart(ordinal=ordinal, bytes=size, rows=rows, digest=_text(p["digest"], _DIGEST))


def _encode(v: object) -> bytes:
    # Strings in schema and parts have already been restricted to ASCII.
    return json.dumps(v, sort_keys=True, separators=(",", ":")).encode("ascii")


def lake_manifest_digest(schema: list[LakeColumn], parts: list[LakePart]) -> str:
    """Verify the ordered metadata and hash the canonical manifest, including empty output."""
    checked = [_part(p, i) for i, p in enumerate(_array(parts, 0, _MAX_PARTS))]
    if sum(int(p["rows"]) for p in checked) > _MAX_ROWS:
        _invalid()
    return hashlib.sha256(_encode({"parts": checked, "schema": _columns(schema)})).hexdigest()


class LakeApiError(Exception):
    """Only status and retry timing. A transport failure has status zero."""

    def __init__(self, status: int, retry_after_seconds: int | None = None) -> None:
        super().__init__(f"Lake request failed (HTTP {status})" if status else "Lake request failed in transit")
        self.status = status
        self.retry_after_seconds = retry_after_seconds


def _unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        _invalid()
    return result


def _origin(value: str) -> str:
    _text(value, r"https?://[^/?#@\\\s]+/?")
    try:
        u = urllib.parse.urlsplit(value)
        if (
            not u.hostname
            or (u.scheme == "http" and u.hostname not in ("127.0.0.1", "localhost", "::1"))
            or u.port == 0
        ):
            _invalid()
    except ValueError:
        raise _Invalid() from None
    return value.rstrip("/")


def _cursor(value: str | None) -> str:
    return "" if value is None else "?cursor=" + urllib.parse.quote(value, safe="")


def _page(v: dict[str, Any], start: int, seen: set[bytes]) -> tuple[list[LakePart], str | None]:
    parts = _array(v["parts"], 0, _MAX_PARTS - start)
    cursor = v["nextCursor"]
    if cursor is not None:
        if not parts or start + len(parts) >= _MAX_PARTS or not isinstance(cursor, str) or not 0 < len(cursor) <= 8192:
            _invalid()
        try:
            key = hashlib.sha256(cursor.encode("utf-8")).digest()
        except UnicodeError:
            raise _Invalid() from None
        if key in seen:
            _invalid()
        seen.add(key)
    return [_part(p, start + i) for i, p in enumerate(parts)], cursor


def _sealed(value: object) -> LakeSealed:
    s = _obj(value, "artifactId digest")
    return LakeSealed(artifactId=_text(s["artifactId"], _OPAQUE), digest=_text(s["digest"], _DIGEST))


class LakeClient:
    """One assignment. Requires its workload bot's own bearer on every request."""

    __slots__ = ("_assignment", "_base", "_dispatch", "_key", "_timeout")

    def __init__(
        self, value: object, *, api_key: str, base_url: str = DEFAULT_LAKE_BASE_URL, timeout: float = 70
    ) -> None:
        v = parse_lake_input(value)
        if v["mode"] != "transform" or not math.isfinite(timeout) or timeout <= 0:
            _invalid()
        self._key = _text(api_key, r"[!-~]+")
        self._assignment = v["assignment"]
        self._dispatch = v["dispatchId"]
        self._timeout = timeout
        self._base = (
            f"{_origin(base_url)}/v1/organizations/{v['organizationId']}/projects/{v['projectId']}"
            f"/pipelines/{v['pipelineId']}/runs/{v['runId']}/steps/{v['nodeId']}"
            f"/assignments/{self._assignment['assignmentId']}"
        )

    def _request(
        self,
        path: str,
        *,
        expected: LakePart | None = None,
        upload: LakePart | None = None,
        body: bytes | None = None,
        seal_key: str | None = None,
    ) -> object:
        step = CURRENT_STEP.get()
        if step is not None and step.is_cancelled():
            raise LakeApiError(0)
        headers = {
            "Authorization": "Bearer " + self._key,
            "Accept-Encoding": "identity",
            "Accept": _ARROW if expected else "application/json",
        }
        method = "GET"
        if upload is not None:
            method = "PUT"
            headers.update(
                {
                    "Content-Type": _ARROW,
                    "Content-Length": upload["bytes"],
                    "X-Lake-Digest": upload["digest"],
                    "X-Lake-Rows": upload["rows"],
                }
            )
        if seal_key is not None:
            method = "POST"
            headers.update({"Content-Type": "application/json", "Idempotency-Key": seal_key})
        limit = int(expected["bytes"]) if expected is not None else _MAX_META
        try:
            res = AbortableRequest().request(
                method, self._base + path, headers, body, self._timeout, max_response=limit
            )
        except HttpError as exc:
            if exc.reason in ("AmbiguousHeaders", "ResponseTooLarge"):
                raise _Invalid() from None
            raise LakeApiError(0) from None
        if res.status != 200 and not (upload is not None and res.status == 201):
            hint = res.headers.get("retry-after", "")
            delay = min(int(hint), 86400) if re.fullmatch("[0-9]{1,12}", hint) else None
            raise LakeApiError(res.status, delay)
        kind = res.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        if res.headers.get("content-encoding", "identity").lower() != "identity":
            _invalid()
        length = res.headers.get("content-length")
        if length is not None and length != str(len(res.body)):
            _invalid()
        if expected is not None:
            if (
                kind != _ARROW
                or length != expected["bytes"]
                or "transfer-encoding" in res.headers
                or res.headers.get("x-lake-digest") != expected["digest"]
                or hashlib.sha256(res.body).hexdigest() != expected["digest"]
            ):
                _invalid()
            return res.body
        if kind != "application/json":
            _invalid()
        try:
            return json.loads(res.body.decode("utf-8"), object_pairs_hook=_unique)
        except (ValueError, RecursionError):
            raise _Invalid() from None

    def open_input(self, name: str) -> "LakeReader":
        """Open a declared input, including its schema when there are no rows."""
        if not isinstance(name, str) or name not in self._assignment["inputs"]:
            _invalid()
        return LakeReader(self, name)

    def resume_output(self) -> "LakeWriter":
        """Load acknowledgements and verify an earlier seal before reproducing output."""
        return LakeWriter(self)

    def _recover(self) -> tuple[list[LakePart], LakeSealed | None]:
        seen: set[bytes] = set()
        cursor: str | None = None
        prior: LakeSealed | None = None
        parts: list[LakePart] = []
        while True:
            p = _obj(self._request("/output" + _cursor(cursor)), "parts nextCursor sealed")
            page, nxt = _page(p, len(parts), seen)
            current = None if p["sealed"] is None else _sealed(p["sealed"])
            if cursor is not None and current != prior:
                _invalid()
            parts.extend(page)
            prior, cursor = current, nxt
            if cursor is None:
                break
        manifest = lake_manifest_digest(self._assignment["schema"], parts)
        if prior is not None and prior["digest"] != manifest:
            _invalid()
        if sum(int(p["bytes"]) for p in parts) > int(self._assignment["maxBytes"]):
            _invalid()
        return parts, prior


class LakeReader:
    """A one-pass iterator yielding metadata and one verified Arrow IPC stream at a time."""

    def __init__(self, client: LakeClient, name: str) -> None:
        # Also protect direct construction, before ever using the credential.
        if not isinstance(name, str) or name not in client._assignment["inputs"]:
            _invalid()
        self._client = client
        self._path = f"/inputs/{name}/parts"
        self._seen: set[bytes] = set()
        self._schema, parts, cursor = self._load(0, None)
        self._iterator = self._read(parts, cursor)

    @property
    def schema(self) -> list[LakeColumn]:
        return _columns(self._schema)

    def _load(self, start: int, cursor: str | None) -> tuple[list[LakeColumn], list[LakePart], str | None]:
        data = _obj(self._client._request(self._path + _cursor(cursor)), "schema parts nextCursor")
        parts, nxt = _page(data, start, self._seen)
        return _columns(data["schema"]), parts, nxt

    def _read(self, parts: list[LakePart], cursor: str | None) -> Iterator[tuple[LakePart, bytes]]:
        ordinal = 0
        while True:
            for p in parts:
                data = self._client._request(f"{self._path}/{ordinal}", expected=p)
                if not isinstance(data, bytes):
                    _invalid()
                ordinal += 1
                yield p, data
            if cursor is None:
                return
            schema, parts, cursor = self._load(ordinal, cursor)
            if schema != self._schema:
                _invalid()

    def __iter__(self) -> Iterator[tuple[LakePart, bytes]]:
        return self._iterator


class LakeWriter:
    """A single ordered output. Reproduce every part starting at zero after a retry."""

    def __init__(self, client: LakeClient) -> None:
        self._client = client
        self._parts, self._prior = client._recover()
        self._ordinal = 0
        self._rows = 0
        self._bytes = 0
        self._failed = False

    def write_part(self, data: bytes, rows: int | str) -> None:
        """Write one complete Arrow IPC stream. A failed writer cannot seal a partial result."""
        if self._failed:
            _invalid()
        self._failed = True
        if not isinstance(data, bytes) or not 0 < len(data) <= _PART_BYTES or self._ordinal >= _MAX_PARTS:
            _invalid()
        n = _count(str(rows) if type(rows) is int else rows)
        if (
            not 0 < int(n) <= 8 * len(data)
            or self._rows + int(n) > _MAX_ROWS
            or self._bytes + len(data) > int(self._client._assignment["maxBytes"])
        ):
            _invalid()
        part = LakePart(ordinal=self._ordinal, bytes=str(len(data)), rows=n, digest=hashlib.sha256(data).hexdigest())
        if self._ordinal < len(self._parts):
            if part != self._parts[self._ordinal]:
                _invalid()
        else:
            if self._prior is not None:
                _invalid()
            ack = self._client._request(f"/output/parts/{self._ordinal}", body=data, upload=part)
            if _part(ack, self._ordinal) != part:
                _invalid()
            self._parts.append(part)
        self._ordinal += 1
        self._rows += int(n)
        self._bytes += len(data)
        self._failed = False

    def seal(self) -> LakeSealed:
        """Bind the schema, row count and all contiguous parts, even for a zero-part output."""
        if self._failed or self._ordinal != len(self._parts):
            _invalid()
        if self._prior is None:
            self._failed = True
            a = self._client._assignment
            digest = lake_manifest_digest(a["schema"], self._parts)
            value = f"{self._client._dispatch}\n{a['assignmentId']}\n{digest}".encode()
            key = "lake-seal-" + hashlib.sha256(value).hexdigest()
            body = _encode(
                {"partCount": self._ordinal, "rows": str(self._rows), "schema": a["schema"], "manifestDigest": digest}
            )
            receipt = _sealed(self._client._request("/output/seal", body=body, seal_key=key))
            if receipt["digest"] != digest:
                _invalid()
            self._prior = receipt
            self._failed = False
        return self._prior.copy()


type _Transform = Callable[[LakeClient, LakeWriter], None]


@overload
def transform_lake(
    ctx: Context,
    name: str,
    fn: _Transform,
    *,
    api_key: str,
    base_url: str = ...,
    timeout: float = ...,
    retry: Mapping[str, Any] | None = ...,
    timeout_ms: int | None = ...,
    id: str | None = ...,
) -> asyncio.Future[LakeSealed]: ...


@overload
def transform_lake(
    ctx: SyncContext,
    name: str,
    fn: _Transform,
    *,
    api_key: str,
    base_url: str = ...,
    timeout: float = ...,
    retry: Mapping[str, Any] | None = ...,
    timeout_ms: int | None = ...,
    id: str | None = ...,
) -> LakeSealed: ...


def transform_lake(
    ctx: Context | SyncContext,
    name: str,
    fn: _Transform,
    *,
    api_key: str,
    base_url: str = DEFAULT_LAKE_BASE_URL,
    timeout: float = 70,
    retry: Mapping[str, Any] | None = None,
    timeout_ms: int | None = None,
    id: str | None = None,
) -> asyncio.Future[LakeSealed] | LakeSealed:
    """Run a plain transform function in one durable step in sync or async workflows.

    Only the sealed receipt or a sanitized failure is recorded. The step runs in
    a worker thread and reproduces the entire ordered output on a retry.
    """

    def perform() -> LakeSealed:
        message = "Lake transform failed"
        try:
            value = parse_lake_input(ctx.input)
            if not lake_matches_run(value, ctx.run.id) or inspect.iscoroutinefunction(fn):
                _invalid()
            lake = LakeClient(value, api_key=api_key, base_url=base_url, timeout=timeout)
            writer = lake.resume_output()
            # A mistakenly returned coroutine must not silently seal zero rows.
            call: Callable[[LakeClient, LakeWriter], object] = fn
            result = call(lake, writer)
            if result is not None:
                if inspect.iscoroutine(result):
                    result.close()
                _invalid()
            return writer.seal()
        except (_Invalid, NonRetriableError):
            raise NonRetriableError(message) from None
        except LakeApiError as e:
            if 300 <= e.status < 500 and e.status not in (408, 429) and not (e.status == 409 and e.retry_after_seconds):
                raise NonRetriableError(message) from None
            if e.retry_after_seconds:
                raise RetryAfterError(message, e.retry_after_seconds * 1000) from None
            raise RuntimeError(message) from None
        except Exception:
            raise RuntimeError(message) from None

    answer: asyncio.Future[LakeSealed] | LakeSealed = ctx.step.run(
        name, perform, retry=retry, timeout_ms=timeout_ms, id=id
    )
    return answer
