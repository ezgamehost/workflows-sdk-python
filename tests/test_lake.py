import json
import threading
from collections.abc import Iterator
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from helpers import FakeLive, entry, invocation, types

from ezgh_workflows import (
    Context,
    LakeApiError,
    LakeClient,
    LakeSealed,
    LakeWriter,
    SyncContext,
    acknowledge_lake,
    decide_lake,
    lake_manifest_digest,
    lake_matches_run,
    parse_lake_input,
    transform_lake,
    workflow,
)
from ezgh_workflows._runtime.execution import execute

EXAMPLE = json.loads(Path(__file__).with_name("lake.json").read_text())
GATE, TRANSFORM, ACTION = EXAMPLE["gate"], EXAMPLE["transform"], EXAMPLE["afterPublish"]
EMPTY, MULTI = EXAMPLE["manifests"]
RUN = "cc18dd82-7a9a-8102-825b-e2d8c2b8b1eb"
BASE = (
    "/v1/organizations/0199a3c2-5b1e-7d40-9f3a-2c8e6b1d4f70/projects/0199a3c2-5b1e-7d40-9f3a-2c8e6b1d4f71"
    "/pipelines/lpl_7t478fy5s012/runs/lpr_987654321xyz/steps/transform/assignments/assign_1"
)
KEY = "workload-bot-test-key"
ARROW = "application/vnd.apache.arrow.stream"
RECEIPT = {"artifactId": "art_1", "digest": MULTI["manifestDigest"]}
PARTS = MULTI["parts"]
SCHEMA = MULTI["schema"]
type Answer = tuple[int, dict[str, str], bytes]


@dataclass
class Seen:
    method: str
    path: str
    headers: dict[str, str]
    data: bytes


@dataclass
class LocalLake:
    url: str = ""
    seen: list[Seen] = field(default_factory=list)
    answers: list[Answer] = field(default_factory=list)

    def client(self, input: object = TRANSFORM) -> LakeClient:
        return LakeClient(input, api_key=KEY, base_url=self.url)


@pytest.fixture
def fake() -> Iterator[LocalLake]:
    lake = LocalLake()

    class Handler(BaseHTTPRequestHandler):
        def handle_one(self) -> None:
            data = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            lake.seen.append(Seen(self.command, self.path, {k.lower(): v for k, v in self.headers.items()}, data))
            if not lake.answers:
                self.send_error(404)
                return
            status, headers, body = lake.answers.pop(0)
            if status == 0:
                self.close_connection = True
                return
            self.send_response(status)
            for k, v in headers.items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(body)

        do_POST = do_PUT = do_GET = handle_one

        def log_message(self, *args: Any) -> None:
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
    thread.start()
    lake.url = f"http://127.0.0.1:{server.server_address[1]}"
    try:
        yield lake
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def reply(obj: object, status: int = 200) -> Answer:
    return status, {"Content-Type": "application/json"}, json.dumps(obj).encode()


def page(parts: list[Any] | None = None, sealed: object = None, cursor: str | None = None) -> Answer:
    return reply({"parts": parts or [], "nextCursor": cursor, "sealed": sealed})


def input_page(parts: list[Any], cursor: str | None = None, schema: object = SCHEMA) -> Answer:
    return reply({"parts": parts, "nextCursor": cursor, "schema": schema})


def arrow(ordinal: int = 0) -> Answer:
    return (
        200,
        {"Content-Type": ARROW, "X-Lake-Digest": PARTS[ordinal]["digest"], "Content-Length": PARTS[ordinal]["bytes"]},
        [b"abc", b"defg"][ordinal],
    )


def start(entries: list[dict[str, Any]] | None = None) -> Any:
    inv = invocation("orders", input=TRANSFORM, entries=entries)
    inv["run"]["id"] = RUN
    return inv


def test_receipts_are_bound_to_each_dispatch_and_manifest() -> None:
    for decision in ("approve", "reject"):
        assert decide_lake(GATE, decision) == dict(GATE["review"], decision=decision)
    with pytest.raises(ValueError):
        decide_lake(GATE, "approved")
    with pytest.raises(ValueError):
        decide_lake(TRANSFORM, "approve")
    assert acknowledge_lake(ACTION) == {"deliveryId": ACTION["delivery"]["deliveryId"]}
    with pytest.raises(ValueError):
        acknowledge_lake(GATE)
    assert lake_matches_run(GATE, "92c10767-130c-83bf-a869-56b7f5af3f65")
    assert lake_matches_run(TRANSFORM, RUN)
    assert lake_matches_run(ACTION, "8fa17755-8ecb-815f-9424-db226ca89fd1")
    assert not lake_matches_run(GATE, RUN)
    for v in EXAMPLE["manifests"]:
        assert lake_manifest_digest(v["schema"], v["parts"]) == v["manifestDigest"]


def test_strict_input_and_origin() -> None:
    assignment = TRANSFORM["assignment"]
    invalid_inputs: list[dict[str, object]] = [
        {"nodeId": "../other"},
        {"epoch": True},
        {"epoch": 2**53},
        {"epoch": 0},
        {"url": "https://attacker"},
        {"assignment": {**assignment, "schema": [{**SCHEMA[0], "required": 1}]}},
        {"assignment": {**assignment, "schema": [{**SCHEMA[0], "type": "decimal(1,2)"}]}},
        {"assignment": {**assignment, "schema": [{**s, "fieldId": 1} for s in SCHEMA]}},
        {"assignment": {**assignment, "inputs": ["clean", "clean"]}},
        {"assignment": {**assignment, "assignmentId": "a?b"}},
        {"assignment": {**assignment, "maxBytes": "0"}},
        {"deadline": "2026-02-29T00:00:00.000Z"},
        {"dispatchId": RUN.upper()},
    ]
    for patch in invalid_inputs:
        with pytest.raises(ValueError):
            parse_lake_input({**TRANSFORM, **patch})
    for url in [
        "http://example.com",
        "https://user@host",
        "https://host/path",
        "https://host?x=1",
        "https://host/#bad",
        "file:///tmp",
    ]:
        with pytest.raises(ValueError):
            LakeClient(TRANSFORM, api_key=KEY, base_url=url)
    with pytest.raises(ValueError):
        LakeClient(TRANSFORM, api_key="")
    assert KEY not in repr(LakeClient(TRANSFORM, api_key=KEY))


def copy(lake: LakeClient, out: LakeWriter) -> None:
    reader = lake.open_input("clean")
    assert reader.schema == SCHEMA
    for part, data in reader:
        out.write_part(data, part["rows"])


async def test_durable_step_resumes_and_replays_only_the_sealed_output(fake: LocalLake) -> None:
    @workflow("orders")
    async def orders(ctx: Context) -> LakeSealed:
        return await transform_lake(ctx, "copy", copy, api_key=KEY, base_url=fake.url)

    inputs = [input_page(PARTS[:1], "signed +/="), arrow(), input_page(PARTS[1:]), arrow(1)]
    fake.answers = [page(PARTS[:1]), *inputs, reply(PARTS[1], 201), reply(RECEIPT), page(PARTS, RECEIPT), *inputs]
    for _ in range(2):
        cmds = await execute(start(), orders, FakeLive())
        assert types(cmds) == ["stepCompleted", "runCompleted"]
        assert cmds[0]["output"] == cmds[1]["output"] == RECEIPT
    assert len(fake.seen) == 12
    assert all(s.path.startswith(BASE + "/") and s.headers["authorization"] == "Bearer " + KEY for s in fake.seen)
    assert parse_qs(urlsplit(fake.seen[3].path).query) == {"cursor": ["signed +/="]}
    [put] = [v for v in fake.seen if v.method == "PUT"]
    assert put.path == BASE + "/output/parts/1" and put.data == b"defg"
    assert put.headers["content-type"] == ARROW and put.headers["content-length"] == "4"
    assert put.headers["x-lake-rows"] == "2" and put.headers["x-lake-digest"] == PARTS[1]["digest"]
    [seal] = [v for v in fake.seen if v.method == "POST"]
    assert seal.path == BASE + "/output/seal" and seal.headers["idempotency-key"] == MULTI["sealKey"]
    assert json.loads(seal.data) == dict(partCount=2, rows="3", schema=SCHEMA, manifestDigest=MULTI["manifestDigest"])
    replay = await execute(start([entry(1, "copy", output=RECEIPT)]), orders, FakeLive())
    assert replay == [{"type": "runCompleted", "output": RECEIPT}]
    refused = await execute(invocation("orders", input=TRANSFORM), orders, FakeLive())
    assert refused[0]["type"] == "stepFailed" and len(fake.seen) == 12


async def test_empty_schema_seal_and_sync_workflow(fake: LocalLake) -> None:
    @workflow("orders")
    def orders(ctx: SyncContext) -> LakeSealed:
        return transform_lake(ctx, "empty", lambda _client, _writer: None, api_key=KEY, base_url=fake.url)

    empty = {"artifactId": "empty", "digest": EMPTY["manifestDigest"]}
    fake.answers = [page(), reply(empty)]
    cmds = await execute(start(), orders, FakeLive())
    assert cmds[-1]["output"] == empty
    seal = fake.seen[-1]
    assert seal.headers["idempotency-key"] == EMPTY["sealKey"]
    assert json.loads(seal.data) == dict(partCount=0, rows="0", schema=SCHEMA, manifestDigest=EMPTY["manifestDigest"])


def test_unconfirmed_writes_and_recovery(fake: LocalLake) -> None:
    fake.answers = [page(PARTS[:1]), (0, {}, b""), page(PARTS[:1], cursor="next"), page(PARTS[1:]), reply(RECEIPT)]
    lake = fake.client()
    out = lake.resume_output()
    out.write_part(b"abc", 1)
    with pytest.raises(LakeApiError):
        out.write_part(b"defg", 2)
    with pytest.raises((ValueError, LakeApiError)):
        out.seal()
    out = lake.resume_output()
    with pytest.raises(ValueError):
        out.seal()
    out.write_part(b"abc", 1)
    out.write_part(b"defg", 2)
    assert out.seal() == RECEIPT
    assert [v.method for v in fake.seen] == ["GET", "PUT", "GET", "GET", "POST"]
    assert fake.seen[3].path.endswith("/output?cursor=next")


def test_conflicting_outputs_never_seal(fake: LocalLake) -> None:
    lake = fake.client()
    for answers in [
        [page(PARTS[1:])],
        [page([], cursor="next")],
        [page(PARTS, {**RECEIPT, "digest": EMPTY["manifestDigest"]})],
        [page(PARTS[:1], RECEIPT, "next"), page(PARTS[1:])],
        [page([{**PARTS[0], "rows": "9223372036854775808"}])],
        [page(PARTS[:1], cursor="next"), page(PARTS[1:], cursor="next")],
    ]:
        fake.answers = answers
        with pytest.raises(ValueError):
            lake.resume_output()
    small = fake.client({**TRANSFORM, "assignment": {**TRANSFORM["assignment"], "maxBytes": "3"}})
    invalid_parts: list[tuple[bytes, int | str]] = [
        (b"long", 1),
        (b"", 1),
        (b"abc", -1),
        (b"abc", "01"),
        (b"abc", 2**63),
        (b"abc", True),
    ]
    for data, count in invalid_parts:
        fake.answers = [page()]
        out = small.resume_output()
        with pytest.raises(ValueError):
            out.write_part(data, count)
    for responses in [[page(PARTS)], [page(), reply(PARTS[1])]]:
        fake.answers = responses
        out = lake.resume_output()
        with pytest.raises(ValueError):
            out.write_part(b"bad", 1)
        with pytest.raises(ValueError):
            out.seal()
    fake.answers = [page(), reply(RECEIPT)]
    with pytest.raises(ValueError):
        lake.resume_output().seal()


def test_verified_input_and_scope(fake: LocalLake) -> None:
    lake = fake.client()
    with pytest.raises(ValueError):
        lake.open_input("other")
    assert not fake.seen
    _, headers, _ = arrow()
    for patch, body in [
        ({}, b"bad"),
        ({"Content-Length": "4"}, b"abcd"),
        ({"X-Lake-Digest": PARTS[1]["digest"]}, b"abc"),
        ({"Content-Type": "text/plain"}, b"abc"),
        ({"Content-Encoding": "gzip"}, b"abc"),
        ({"Content-Length": ""}, b"abc"),
    ]:
        fake.answers = [input_page(PARTS[:1]), (200, {**headers, **patch}, body)]
        with pytest.raises(ValueError):
            next(iter(lake.open_input("clean")))
    for answers in [
        [input_page(PARTS[:1], "next"), arrow(), input_page(PARTS[1:], schema=SCHEMA[:1])],
        [input_page([{**PARTS[0], "bytes": "8388609"}])],
        [
            (
                200,
                {"Content-Type": "application/json"},
                b'{"schema":[],"schema":' + json.dumps(SCHEMA).encode() + b',"parts":[],"nextCursor":null}',
            )
        ],
    ]:
        fake.answers = answers
        with pytest.raises(ValueError):
            list(lake.open_input("clean"))
    fake.answers = [(307, {"Location": fake.url + "/forbidden"}, KEY.encode())]
    with pytest.raises(LakeApiError) as exc:
        lake.resume_output()
    assert exc.value.status == 307 and KEY not in str(exc.value)
    assert all("forbidden" not in v.path for v in fake.seen)


@pytest.mark.parametrize("status", [200, 403, 429, 503])
async def test_step_errors_never_expose_secrets(fake: LocalLake, status: int) -> None:
    def fail(_client: LakeClient, _out: LakeWriter) -> None:
        raise RuntimeError(KEY)

    @workflow("orders")
    async def orders(ctx: Context) -> LakeSealed:
        return await transform_lake(ctx, "copy", fail, api_key=KEY, base_url=fake.url)

    fake.answers = [page() if status == 200 else (status, {"Retry-After": "17"}, KEY.encode())]
    [cmd] = await execute(start(), orders, FakeLive())
    assert cmd["type"] == "stepFailed" and KEY not in json.dumps(cmd)
    assert cmd["retryable"] is (status != 403)
    if status in (429, 503):
        assert cmd["retryAfterMs"] == 17000


@pytest.mark.parametrize("rows", ["0", "25"])
def test_nonempty_part_row_bounds(rows: str) -> None:
    with pytest.raises(ValueError):
        lake_manifest_digest(SCHEMA, [{"ordinal": 0, "bytes": "3", "rows": rows, "digest": PARTS[0]["digest"]}])
