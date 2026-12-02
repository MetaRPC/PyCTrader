"""A stream of events that subscribes again by itself and always gives the newest values."""
from __future__ import annotations

import asyncio
import logging
import time
from collections import OrderedDict
from typing import Any, Awaitable, Callable, Optional

import grpc

from .. import ctrader_pb2 as pb
from .errors import ApiException, account_closed, stream_may_continue

_LOG = logging.getLogger("MetaRpcCTrader")

#: Called as (stream name, reason) before a stream subscribes again.
ReconnectCallback = Callable[[str, ApiException], Any]


_CATCH_UP = 0.5  # seconds at most


class _Feed:
    """The part that reads. It does not refer to the EventStream, so that a forgotten EventStream can end it."""

    def __init__(self, name: str, subscribe: Callable[[], Awaitable[Any]], leave: Callable[[Any], None], closed: Callable[[], bool],
                 on_reconnect: Optional[ReconnectCallback], silence: Callable[[], float]):
        self.name, self.subscribe, self.leave, self.closed, self.on_reconnect, self.silence = name, subscribe, leave, closed, on_reconnect, silence
        self.waiting: "OrderedDict[str, pb.StreamEvent]" = OrderedDict()  # the newest event per symbol (or the newest list)
        self.error: Optional[ApiException] = None
        self.ended = self.stopped = False
        self.arrived = 0
        self.given = time.monotonic()
        self.loop_ran = True  # since the last event was handed out
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.task: Optional[asyncio.Task] = None
        self.news: Optional[asyncio.Event] = None

    def start(self) -> None:
        loop = asyncio.get_running_loop()
        if self.loop is None:
            self.loop, self.news = loop, asyncio.Event()
            self.task = loop.create_task(self._run())
        elif self.loop is not loop:
            raise ApiException("WRONG_EVENT_LOOP", "this stream belongs to another event loop", grpc.StatusCode.FAILED_PRECONDITION)

    def mark(self) -> None:
        self.loop_ran = True

    def stop(self) -> None:
        """From any thread, task or signal handler."""
        self.stopped = True
        if self.loop is not None and not self.loop.is_closed():
            try:
                self.loop.call_soon_threadsafe(self._stop_now)
            except RuntimeError:
                pass  # the loop was closed meanwhile

    def _stop_now(self) -> None:
        if self.task is not None:
            self.task.cancel()
        if self.news is not None:
            self.news.set()

    async def _run(self) -> None:
        try:
            await self._read()
        except asyncio.CancelledError:
            if not self.stopped:  # nobody asked for it: the loop is being shut down
                self.error = ApiException("CANCELLED", "the stream was cancelled", grpc.StatusCode.CANCELLED)
        except ApiException as error:
            self.error = error
        except Exception as error:
            self.error = ApiException("INTERNAL", f"the stream failed: {type(error).__name__}", grpc.StatusCode.INTERNAL)
        finally:
            self.ended = True
            assert self.news is not None
            self.news.set()

    async def _read(self) -> None:
        wait = 0.5
        while True:
            call = await self.subscribe()
            reading: Optional[asyncio.Future] = None
            lost: Optional[ApiException] = None
            try:
                while lost is None:
                    # Not "async for event in call": that makes the call refer to itself, and the socket then stays open after close()
                    # until Python's garbage collector happens to run.
                    reading = asyncio.ensure_future(call.read())
                    await asyncio.wait((reading,), timeout=self.silence())
                    if not reading.done():
                        lost = ApiException("STREAM_SILENT", "STREAM_SILENT: nothing arrived for too long; subscribing again.", grpc.StatusCode.DEADLINE_EXCEEDED)
                    elif reading.cancelled():
                        lost = ApiException("CANCELLED", "the stream was cancelled; subscribing again.", grpc.StatusCode.CANCELLED)
                    else:
                        event = reading.result()
                        if event is grpc.aio.EOF:
                            # The service ends streams normally when it is updated. The client is expected to subscribe again.
                            lost = ApiException("STREAM_ENDED", "STREAM_ENDED: the service ended the stream; subscribing again.", grpc.StatusCode.OK)
                        elif event is None:
                            raise ApiException("INTERNAL", "an event of the service could not be read", grpc.StatusCode.INTERNAL)
                        else:
                            wait = 0.5
                            self._deliver(event)
            except grpc.aio.AioRpcError as error:
                lost = ApiException.from_rpc(error)
                if not self.closed() and not stream_may_continue(error):
                    raise lost from error
            finally:
                self.leave(call)
                if reading is not None:
                    # The call is cancelled, so this is quick. Without it gRPC would deliver its last event to a loop that may be closed by then.
                    await asyncio.wait((reading,), timeout=10.0)
                    await asyncio.sleep(0.02)
                    if not reading.cancel() and not reading.cancelled():
                        reading.exception()  # seen: no "never retrieved" warning
                reading = call = None
            if self.closed():
                raise account_closed()
            if self.on_reconnect is not None:
                try:
                    self.on_reconnect(self.name, lost)
                except Exception:
                    _LOG.exception("The on_reconnect callback of %s failed. The stream goes on.", self.name)
            await asyncio.sleep(wait)
            wait = min(wait * 2, 10.0)

    def _deliver(self, event: pb.StreamEvent) -> None:
        key = event.quote.symbol_id if event.HasField("quote") else ""
        self.waiting[key] = event  # an older one that nobody took is replaced, and keeps its place
        self.arrived += 1
        assert self.news is not None
        self.news.set()


class EventStream:
    """Events of one stream. Use it with ``async for``, best inside ``async with``.

    When your loop is slower than the stream you get the newest price of every symbol, or the newest list; older events are left out.
    ``sequence`` and ``timestamp_ms`` of the event show it.

    ``stop()`` ends the loop quietly, from any thread, task or signal handler. Cancelling the task that reads also ends the stream.
    """

    def __init__(self, feed: _Feed):
        self._feed = feed

    def __repr__(self) -> str:
        return f"<{type(self).__name__} {self._feed.name}>"

    def __aiter__(self) -> "EventStream":
        return self

    async def __anext__(self) -> pb.StreamEvent:
        feed = self._feed
        if feed.stopped:
            raise StopAsyncIteration
        feed.start()
        assert feed.news is not None and feed.loop is not None
        try:
            if not feed.loop_ran and time.monotonic() - feed.given > 0.05:
                await self._catch_up()
            while True:
                if feed.stopped:
                    raise StopAsyncIteration
                if feed.waiting:
                    feed.given, feed.loop_ran = time.monotonic(), False
                    feed.loop.call_later(0.01, feed.mark)
                    return feed.waiting.popitem(last=False)[1]
                if feed.ended:
                    if feed.error is not None:
                        raise feed.error
                    raise StopAsyncIteration
                feed.news.clear()
                await feed.news.wait()
        except asyncio.CancelledError:
            feed.stop()
            raise

    async def _catch_up(self) -> None:
        """The caller blocked the event loop (time.sleep, a long calculation). What has arrived meanwhile is read first."""
        feed, until = self._feed, time.monotonic() + _CATCH_UP
        while time.monotonic() < until and not (feed.ended or feed.stopped):
            before = feed.arrived
            await asyncio.sleep(0.1)  # on a busy computer nothing may arrive for a while, although more is waiting
            if feed.arrived == before:
                return

    def stop(self) -> None:
        """Ends the stream from any thread, task or signal handler. The loop that reads it ends quietly."""
        self._feed.stop()

    async def aclose(self) -> None:
        """Ends the stream and waits until its call is closed."""
        feed = self._feed
        feed.stop()
        if feed.task is not None and feed.loop is asyncio.get_running_loop():
            feed._stop_now()
            await asyncio.wait((feed.task,))

    async def __aenter__(self) -> "EventStream":
        return self

    async def __aexit__(self, *_: Any) -> None:
        await self.aclose()

    def __del__(self) -> None:
        feed = getattr(self, "_feed", None)
        if feed is not None and not feed.ended:
            feed.stop()
