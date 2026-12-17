import asyncio
import typing

from telegrinder.api.api import API
from telegrinder.bot.dispatch import dispatch as dp
from telegrinder.bot.dispatch.abc import ABCDispatch
from telegrinder.bot.polling import polling as pg
from telegrinder.bot.polling.abc import ABCPolling
from telegrinder.modules import logger
from telegrinder.tools.fullname import fullname
from telegrinder.tools.global_context.builtin_context import TelegrinderContext
from telegrinder.tools.lifespan import Lifespan
from telegrinder.tools.loop_wrapper import LoopWrapper

TELEGRINDER_CONTEXT: typing.Final = TelegrinderContext()


class Telegrinder[Dispatch: ABCDispatch = dp.Dispatch, Polling: ABCPolling = pg.Polling]:
    @typing.overload
    def __init__(self, api: API, *, tasks_concurrency_limit: int | None = None) -> None: ...

    @typing.overload
    def __init__(
        self,
        api: API,
        *,
        polling: Polling,
        tasks_concurrency_limit: int | None = None,
    ) -> None: ...

    @typing.overload
    def __init__(
        self,
        api: API,
        *,
        dispatch: Dispatch,
        tasks_concurrency_limit: int | None = None,
    ) -> None: ...

    @typing.overload
    def __init__(
        self,
        api: API,
        *,
        polling: Polling = ...,
        dispatch: Dispatch = ...,
        loop_wrapper: LoopWrapper = ...,
        tasks_concurrency_limit: int | None = ...,
    ) -> None: ...

    def __init__(
        self,
        api: API,
        *,
        dispatch: Dispatch | None = None,
        polling: Polling | None = None,
        loop_wrapper: LoopWrapper = TELEGRINDER_CONTEXT.loop_wrapper,
        tasks_concurrency_limit: int | None = None,
    ) -> None:
        if tasks_concurrency_limit is not None and tasks_concurrency_limit < 1:
            raise ValueError("tasks_concurrency_limit must be a positive integer or None")
        self.api = api
        self.loop_wrapper = loop_wrapper
        self.dispatch = typing.cast("Dispatch", dispatch or dp.Dispatch())
        self.polling = typing.cast("Polling", polling or pg.Polling(api))
        self.tasks_concurrency_limit = tasks_concurrency_limit

    def __repr__(self) -> str:
        return "<{}: api={!r}, dispatch={!r}, polling={!r}, loop_wrapper={!r}>".format(
            fullname(self),
            self.api,
            self.dispatch,
            self.polling,
            self.loop_wrapper,
        )

    @property
    def on(self) -> Dispatch:
        return self.dispatch

    @property
    def lifespan(self) -> Lifespan:
        return self.loop_wrapper.lifespan

    async def drop_pending_updates(self) -> None:
        logger.debug("Dropping pending updates")
        await self.api.delete_webhook(drop_pending_updates=True)

    async def run_polling(
        self,
        *,
        offset: int | None = None,
        skip_updates: bool = False,
    ) -> None:
        if offset is not None:
            self.polling.offset = offset

        if skip_updates:
            await self.drop_pending_updates()

        semaphore = (
            asyncio.Semaphore(self.tasks_concurrency_limit) if self.tasks_concurrency_limit is not None else None
        )

        async def process_update(update: typing.Any) -> None:
            if semaphore is None:
                await self.dispatch.feed(self.api, update)
            else:
                async with semaphore:
                    await self.dispatch.feed(self.api, update)

        async for updates in self.polling.listen():
            for update in updates:
                self.loop_wrapper.add_task(process_update(update))

    def run_forever(self, *, offset: int | None = None, skip_updates: bool = False) -> None:
        logger.info("Running blocking polling (id={})", self.api.id)
        self.loop_wrapper.add_task(self.run_polling(offset=offset, skip_updates=skip_updates))
        self.loop_wrapper.run()


__all__ = ("Telegrinder",)
