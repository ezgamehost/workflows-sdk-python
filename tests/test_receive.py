import asyncio
import json
import threading
from typing import Any

import pytest
from helpers import FakeLive, entry, invocation, sid, types

import ezgh_workflows._http as http
from ezgh_workflows import Context, RunCancelledError, SyncContext, workflow
from ezgh_workflows._runtime.execution import execute
from ezgh_workflows._runtime.live import CheckpointFailed, HttpLive, InvocationSuperseded

WIRE: list[dict[str, Any]] = [
    {"id": "0199a3d0-3333-7000-8000-000000000001", "body": "look", "sentAt": "2026-12-24T09:00:00.123Z"},
    {"id": "0199a3d0-3333-7000-8000-000000000002", "body": {"stop": True}, "sentAt": "2026-12-24T09:00:01.000Z"},
]
WORK = entry(1, "work", output=1)


def inbox(seen: list[Any]) -> Any:
    @workflow("inbox")
    async def wf(ctx: Context) -> Any:
        await ctx.step.run("work", lambda: 1)
        got = await ctx.step.receive("message")
        seen.append(got)
        return [m["body"] for m in got]

    return wf


async def test_pending_commands_are_checkpointed_before_the_messages_are_taken() -> None:
    seen: list[Any] = []
    live = FakeLive(inbox=[WIRE])
    cmds = await execute(invocation("inbox"), inbox(seen), live)
    assert [types(cp["commands"]) for cp in live.checkpoints] == [["stepStarted"], ["stepCompleted"]]
    assert live.receives == [(sid("message"), "message", 2)]
    assert seen == [WIRE] and cmds == [{"type": "runCompleted", "output": ["look", {"stop": True}]}]


async def test_nothing_pending_sends_no_checkpoint_and_no_messages_is_an_empty_list() -> None:
    seen: list[Any] = []
    live = FakeLive(inbox=[[]])
    cmds = await execute(invocation("inbox", entries=[WORK]), inbox(seen), live)
    assert live.checkpoints == [] and seen == [[]] and cmds == [{"type": "runCompleted", "output": []}]


async def test_replay_returns_the_recorded_messages() -> None:
    seen: list[Any] = []
    live = FakeLive()
    await execute(
        invocation("inbox", entries=[WORK, entry(2, "message", kind="value", output=WIRE)]), inbox(seen), live
    )
    assert seen == [WIRE] and live.receives == []


def test_sync_workflows_receive_too() -> None:
    @workflow("syncinbox")
    def wf(ctx: SyncContext) -> Any:
        return [len(ctx.step.receive("message")), len(ctx.step.receive("message"))]

    live = FakeLive(inbox=[WIRE, []])
    cmds = asyncio.run(execute(invocation("syncinbox"), wf, live))
    assert cmds == [{"type": "runCompleted", "output": [2, 0]}]
    assert [r[0] for r in live.receives] == [sid("message"), sid("message", 1)]


async def test_it_is_refused_while_cancelling_and_left_pending_by_a_step_invocation() -> None:
    @workflow("cleanup")
    async def cleanup(ctx: Context) -> Any:
        try:
            await ctx.step.sleep("wait", "1h")
        except RunCancelledError:
            await ctx.step.receive("message")

    live = FakeLive(inbox=[WIRE])
    [failed] = await execute(invocation("cleanup", cancel=True), cleanup, live)
    assert failed["error"]["code"] == "workflows.cancelled" and live.receives == []
    step = invocation("inbox", entries=[WORK], kind="step", target=sid("later"))
    assert await execute(step, inbox([]), live) == [] and live.receives == []


async def test_no_messages_are_taken_after_a_heartbeat_reported_a_cancel() -> None:
    cancelled = threading.Event()

    @workflow("stopped")
    async def stopped(ctx: Context) -> Any:
        await ctx.step.run("work", cancelled.set)
        return await ctx.step.receive("message")

    live = FakeLive(inbox=[WIRE])
    cmds = await execute(invocation("stopped"), stopped, live, cancel_event=cancelled)
    assert types(cmds) == ["stepCompleted"] and live.receives == []


@pytest.mark.parametrize("bad", ["", "has space", "a:b", "x" * 65, None])
async def test_a_bad_name_is_a_value_error(bad: Any) -> None:
    @workflow("bad")
    async def wf(ctx: Context) -> Any:
        return await ctx.step.receive(bad)

    [failed] = await execute(invocation("bad"), wf, FakeLive())
    assert failed["type"] == "runFailed" and failed["error"]["name"] == "ValueError"


async def test_messages_go_into_steps_children_and_the_output_as_they_are() -> None:
    @workflow("forward")
    async def forward(ctx: Context) -> Any:
        got = await ctx.step.receive("message")
        kept = await ctx.step.run("keep", lambda: got)
        if ctx.input:
            await ctx.step.invoke("child", workflow="child", input=got)
        return kept

    live = FakeLive(inbox=[WIRE, WIRE])
    kept, done = await execute(invocation("forward"), forward, live)
    assert kept["output"] == WIRE and done == {"type": "runCompleted", "output": WIRE}
    cmds = await execute(invocation("forward", input=True), forward, live)
    assert cmds[-1]["type"] == "invoke" and cmds[-1]["input"] == WIRE


async def test_the_live_call(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[Any, ...]] = []
    answers = [
        (503, {}),
        (200, {"messages": WIRE}),
        (409, {}),
        (400, {}),
        (200, {"messages": None}),
        (200, {"messages": [{"id": "m"}]}),
    ]

    def request(method: str, url: str, headers: dict[str, str], body: bytes, timeout: float) -> http.Response:
        calls.append((method, url, headers["Authorization"], json.loads(body)))
        status, payload = answers.pop(0)
        return http.Response(status, {}, json.dumps(payload).encode())

    monkeypatch.setattr("ezgh_workflows._runtime.live.request", request)
    live = HttpLive("http://live.test", "tok", first_delay=0)
    assert await live.receive("s1", "message") == WIRE
    sent = ("POST", "http://live.test/v1/invocations/receive", "Bearer tok", {"stepId": "s1", "name": "message"})
    assert calls == [sent, sent]
    with pytest.raises(InvocationSuperseded):
        await live.receive("s1", "message")
    for _ in range(3):
        with pytest.raises(CheckpointFailed):
            await live.receive("s1", "message")
    assert len(calls) == 6
