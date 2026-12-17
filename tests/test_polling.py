import asyncio
import datetime
import typing
from types import SimpleNamespace

import pytest

from telegrinder.bot.bot import Telegrinder
from telegrinder.bot.dispatch.abc import ABCDispatch
from telegrinder.bot.polling.polling import Polling
from telegrinder.tools.loop_wrapper import LoopWrapper
from telegrinder.types.objects import Update


@pytest.mark.asyncio()
async def test_polling_stop_interrupts_listen(api_instance, monkeypatch):
    polling = Polling(api_instance, timeout=0.0)
    request_started = asyncio.Event()

    async def get_updates():
        request_started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(polling, "get_updates", get_updates)

    async def consume_polling():
        async for _updates in polling.listen():
            pass

    task = asyncio.create_task(consume_polling())
    await asyncio.wait_for(request_started.wait(), timeout=1.0)

    polling.stop()

    await asyncio.wait_for(task, timeout=1.0)
    assert not polling.running


def test_polling_defaults_are_long_polling(api_instance):
    polling = Polling(api_instance)

    assert polling.timeout == datetime.timedelta(seconds=30)
    assert polling.limit is None


def test_telegrinder_tasks_concurrency_limit_defaults_to_none(api_instance):
    bot = Telegrinder(api_instance)

    assert bot.tasks_concurrency_limit is None


@pytest.mark.parametrize("limit", [0, -1])
def test_telegrinder_rejects_non_positive_tasks_concurrency_limit(api_instance, limit):
    with pytest.raises(ValueError, match="tasks_concurrency_limit"):
        Telegrinder(api_instance, tasks_concurrency_limit=limit)


@pytest.mark.asyncio()
@pytest.mark.parametrize(("limit", "expected_max"), [(None, 4), (2, 2)])
async def test_run_polling_respects_tasks_concurrency_limit(api_instance, limit, expected_max):
    class _TestPolling(Polling):
        def listen(self):
            async def generator():
                yield [typing.cast("Update", SimpleNamespace(update_id=i)) for i in range(4)]

            return generator()

    class _LoopWrapper:
        def __init__(self) -> None:
            self.tasks: set[asyncio.Task[typing.Any]] = set()

        def add_task(self, task: typing.Coroutine[typing.Any, typing.Any, typing.Any], /) -> None:
            created = asyncio.create_task(task)
            self.tasks.add(created)
            created.add_done_callback(self.tasks.discard)

    class _Dispatch:
        def __init__(self) -> None:
            self.started = 0
            self.current = 0
            self.maximum = 0
            self.finished = 0
            self.release = asyncio.Event()
            self.all_done = asyncio.Event()

        async def feed(self, api, update) -> None:
            self.started += 1
            self.current += 1
            self.maximum = max(self.maximum, self.current)
            await self.release.wait()
            self.current -= 1
            self.finished += 1
            if self.finished == 4:
                self.all_done.set()

    polling = _TestPolling(api_instance, timeout=0)
    dispatch = _Dispatch()
    loop_wrapper = _LoopWrapper()
    bot = Telegrinder(
        api_instance,
        polling=polling,
        dispatch=typing.cast("ABCDispatch", dispatch),
        loop_wrapper=typing.cast("LoopWrapper", loop_wrapper),
        tasks_concurrency_limit=limit,
    )

    await bot.run_polling()
    await asyncio.sleep(0)
    await asyncio.sleep(0)

    assert dispatch.started == expected_max
    assert dispatch.maximum == expected_max

    dispatch.release.set()
    await asyncio.wait_for(dispatch.all_done.wait(), timeout=1.0)
    if loop_wrapper.tasks:
        await asyncio.gather(*tuple(loop_wrapper.tasks))

    assert dispatch.finished == 4
    assert dispatch.maximum == expected_max
