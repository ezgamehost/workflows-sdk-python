import asyncio
from typing import Any

import pytest
from helpers import FakeLive, entry, invocation, sid, types

from ezgh_workflows import Context, RunCancelledError, SyncContext, workflow
from ezgh_workflows._runtime.execution import execute


@workflow("patched")
async def patched(ctx: Context) -> Any:
    if await ctx.step.patched("v2"):
        return await ctx.step.run("new", lambda: "new")
    return await ctx.step.run("old", lambda: "old")


def recorded(value: bool) -> dict[str, Any]:
    return {"type": "valueRecorded", "stepId": "patched:v2", "name": "patched:v2", "value": value}


def answer(seq: int, value: bool) -> dict[str, Any]:
    return entry(seq, "patched:v2", step_id="patched:v2", kind="value", output=value)


async def test_a_new_run_takes_the_new_path_and_records_it() -> None:
    live = FakeLive()
    cmds = await execute(invocation("patched"), patched, live)
    assert live.checkpoints[0]["commands"][0] == recorded(True)
    assert cmds[-1] == {"type": "runCompleted", "output": "new"}


@pytest.mark.parametrize("status", ["retrying", "completed"])
async def test_a_run_past_the_point_on_older_code_takes_the_old_path(status: str) -> None:
    live = FakeLive()
    cmds = await execute(invocation("patched", entries=[entry(1, "old", status, output="old")]), patched, live)
    sent = [c for cp in live.checkpoints for c in cp["commands"]] + cmds
    assert sent[0] == recorded(False) and cmds[-1] == {"type": "runCompleted", "output": "old"}


async def test_replay_returns_the_record() -> None:
    cmds = await execute(invocation("patched", entries=[answer(1, True)]), patched, FakeLive())
    assert cmds[-1]["output"] == "new"
    journal = [entry(1, "old", output="old"), answer(2, False)]
    assert await execute(invocation("patched", entries=journal), patched, FakeLive()) == [
        {"type": "runCompleted", "output": "old"}
    ]


async def test_entries_of_registered_calls_are_claimed() -> None:
    @workflow("beside")
    async def beside(ctx: Context) -> Any:
        async def second() -> bool:
            await ctx.step.run("b", lambda: 2)
            return await ctx.step.patched("v2")

        _, new = await asyncio.gather(ctx.step.run("a", lambda: 1), second())
        return new

    journal = [entry(1, "a", "running", attempt=0), entry(2, "b", output=2)]
    assert await execute(invocation("beside", entries=journal), beside, FakeLive()) == [recorded(True)]


async def test_the_same_id_again_is_the_same_answer_recorded_once() -> None:
    @workflow("again")
    async def again(ctx: Context) -> Any:
        both = await asyncio.gather(ctx.step.patched("v2"), ctx.step.patched("v2"))
        return [*both, await ctx.step.patched("v2")]

    done = {"type": "runCompleted", "output": [True, True, True]}
    assert await execute(invocation("again"), again, FakeLive()) == [recorded(True), done]
    assert await execute(invocation("again", entries=[answer(1, True)]), again, FakeLive()) == [done]


def test_sync_workflows_ask_too() -> None:
    @workflow("syncpatched")
    def wf(ctx: SyncContext) -> Any:
        return [ctx.step.patched("v2"), ctx.step.patched("v2")]

    cmds = asyncio.run(execute(invocation("syncpatched"), wf, FakeLive()))
    assert cmds == [recorded(True), {"type": "runCompleted", "output": [True, True]}]


async def test_it_answers_while_cancelling() -> None:
    @workflow("cleanup")
    async def cleanup(ctx: Context) -> Any:
        await ctx.step.patched("v2")  # the cancel goes to the sleep, not here
        try:
            await ctx.step.sleep("wait", "1h")
        except RunCancelledError:
            if await ctx.step.patched("v2") and await ctx.step.patched("v3"):
                await ctx.step.run("clean", lambda: 1)
            raise

    live = FakeLive()
    cmds = await execute(invocation("cleanup", cancel=True), cleanup, live)
    first = live.checkpoints[0]["commands"]
    assert types(first) == ["valueRecorded", "valueRecorded", "stepStarted"]
    assert [c["name"] for c in first] == ["patched:v2", "patched:v3", "clean"]
    assert types(cmds) == ["stepCompleted", "runFailed"] and cmds[1]["error"]["code"] == "workflows.cancelled"


async def test_a_retired_patchs_record_does_not_count() -> None:
    journal = [entry(1, "patched:v1", step_id="patched:v1", kind="value", output=True)]
    cmds = await execute(invocation("patched", entries=journal), patched, FakeLive())
    assert cmds[-1] == {"type": "runCompleted", "output": "new"}


async def test_a_step_invocation_answers_without_recording() -> None:
    @workflow("planned")
    async def planned(ctx: Context) -> Any:
        if await ctx.step.patched("v2") or await ctx.step.patched("v2"):
            return await ctx.step.run("new", lambda: "new")
        return await asyncio.gather(ctx.step.run("a", lambda: 1), ctx.step.run("b", lambda: 2))

    journal = [entry(1, "a", "running", attempt=0), entry(2, "b", "running", attempt=0)]
    live = FakeLive()
    cmds = await execute(invocation("planned", entries=journal, kind="step", target=sid("b")), planned, live)
    assert [types(cp["commands"]) for cp in live.checkpoints] == [["stepStarted"]]
    assert cmds == [{"type": "stepCompleted", "stepId": sid("b"), "name": "b", "output": 2}]


async def test_a_step_invocation_runs_a_target_it_has_reached_before_answering() -> None:
    @workflow("racing")
    async def racing(ctx: Context) -> Any:
        waits = {ctx.step.patched("v2"), ctx.step.run("a", lambda: 1)}
        await asyncio.wait(waits, return_when=asyncio.FIRST_COMPLETED)

    journal = [entry(1, "a", "running", attempt=0)]
    cmds = await execute(invocation("racing", entries=journal, kind="step", target=sid("a")), racing, FakeLive())
    assert types(cmds) == ["stepCompleted"]


@pytest.mark.parametrize("bad", ["", "has space", "a:b", "v2\n", "x" * 101, None])
async def test_a_bad_id_is_a_value_error(bad: Any) -> None:
    @workflow("bad")
    async def wf(ctx: Context) -> Any:
        return await ctx.step.patched(bad)

    [failed] = await execute(invocation("bad"), wf, FakeLive())
    assert failed["type"] == "runFailed" and failed["error"]["name"] == "ValueError"
