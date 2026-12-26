"""Synchronous live NATS pub/sub with ordered callbacks outside the network loop."""

from __future__ import annotations

import asyncio
from concurrent.futures import TimeoutError as FutureTimeout
import inspect
import logging
import queue
import socket
import ssl
import threading
import time
from urllib.parse import urlsplit, urlunsplit

__version__ = "0.4.0"


class NatsTransportError(Exception):
    """A connection, transport operation, or callback failed."""

    def __init__(self, message="", *, operation=None, stage=None):
        super().__init__(message)
        self.operation = operation
        self.stage = stage


class NatsTransportTimeout(NatsTransportError):
    """A transport operation exceeded its local waiting allowance."""


def _seconds(value, name):
    if (isinstance(value, bool) or not isinstance(value, (int, float))
            or not 0 < value <= threading.TIMEOUT_MAX):
        raise NatsTransportError(f"{name} must be a positive finite number up to {threading.TIMEOUT_MAX:g}s")
    return float(value)


def _synchronous(callback):
    return callable(callback) and not (
        inspect.iscoroutinefunction(callback)
        or inspect.iscoroutinefunction(getattr(callback, "__call__", None))
    )


class _CallbackWorker:
    """One daemon worker per subscription; the client owns the bounded backlog."""

    def __init__(self, owner, callback, *, errors=False):
        self.owner = owner
        self.callback = callback
        self.errors = errors
        self.jobs = queue.Queue(maxsize=128 if errors else 1)
        self.stopped = threading.Event()
        self.thread = threading.Thread(
            target=self._run,
            name="nats-transport-errors" if errors else "nats-transport-callback",
            daemon=True,
        )
        self.thread.start()

    def put(self, data, future=None):
        if self.stopped.is_set():
            raise NatsTransportError("NATS callback worker is closed")
        self.jobs.put_nowait((data, future))

    def stop(self):
        self.stopped.set()
        try:
            self.jobs.put_nowait(None)
        except queue.Full:
            pass

    def _run(self):
        try:
            self._process_jobs()
        finally:
            # Failed subscriptions must not retain their callbacks forever.
            # Once shutdown starts, close owns and joins the entire list.
            with self.owner._state_lock:
                if not self.owner._closed:
                    self.owner._workers.remove(self)

    def _process_jobs(self):
        while not self.stopped.is_set():
            job = self.jobs.get()
            if job is None or self.stopped.is_set():
                return
            self._invoke(*job)
            # Leave no reference to the body while waiting for the next job.
            del job

    def _invoke(self, data, future):
        error = None
        try:
            result = self.callback(data)
            if inspect.isawaitable(result):
                if inspect.iscoroutine(result):
                    result.close()
                raise NatsTransportError("callbacks must be synchronous")
        except BaseException as exc:
            error = self.owner._error("callback", exc)
        if future is None:
            if error is not None:
                self.owner._logger.error("NATS error handler failed: %s", error)
        else:
            try:
                self.owner._loop.call_soon_threadsafe(self._complete, future, error)
            except RuntimeError:
                # A timed-out shutdown can outlive a running user callback.
                pass

    @staticmethod
    def _complete(future, error):
        if not future.done():
            if error is None:
                future.set_result(None)
            else:
                future.set_exception(error)


class NatsTransport:
    """Carry bytes over Core NATS; application protocols stay with the caller.

    Callbacks run serially within each subscription on dedicated daemon threads.
    publish() queues locally; flush() confirms a server round trip. Neither
    confirms recipient processing. No messages are retried by this wrapper.
    """

    def __init__(
        self,
        server="nats://127.0.0.1:4222",
        *,
        connect_timeout=5.0,
        operation_timeout=5.0,
        close_timeout=5.0,
        pending_msgs_limit=1024,
        pending_bytes_limit=8 * 1024 * 1024,
        on_error=None,
        **nats_options,
    ):
        self.connect_timeout = _seconds(connect_timeout, "connect_timeout")
        self.operation_timeout = _seconds(operation_timeout, "operation_timeout")
        self.close_timeout = _seconds(close_timeout, "close_timeout")
        for name, value in (
            ("pending_msgs_limit", pending_msgs_limit),
            ("pending_bytes_limit", pending_bytes_limit),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise NatsTransportError(f"{name} must be a positive integer")
        if on_error is not None and not _synchronous(on_error):
            raise NatsTransportError("on_error must be a synchronous callable")
        if "error_cb" in nats_options:
            raise NatsTransportError("use on_error instead of error_cb")
        if "servers" in nats_options:
            raise NatsTransportError("supply the server URL using server")
        if not isinstance(server, str):
            raise NatsTransportError("server must be a NATS URL string")
        try:
            address = urlsplit(server)
            host, port = address.hostname, address.port or 4222
            if address.scheme not in {"nats", "tls"} or not host:
                raise ValueError
        except ValueError:
            raise NatsTransportError("server must be a valid nats:// or tls:// URL") from None
        try:
            import nats
        except ModuleNotFoundError as exc:
            raise NatsTransportError("install dependency: python3 -m pip install nats-py") from exc

        safe_host = f"[{host}]" if ":" in host else host
        self.server = server
        self._address = urlunsplit((address.scheme, f"{safe_host}:{port}", "", "", ""))
        self._host, self._port = host, port
        self._nats = nats
        self._options = nats_options
        self._pending_msgs_limit = pending_msgs_limit
        self._pending_bytes_limit = pending_bytes_limit
        self._logger = logging.getLogger(__name__)
        self._nc = None
        self._connect_task = None
        self._closed = False
        self._finished = threading.Event()
        self._close_error = None
        self._state_lock = threading.Lock()
        self._workers = []
        self._last_connect_error = None
        self._connect_stage = "name lookup or TCP connection"
        self._connected_once = False
        self._disconnected_at = None
        self._connection_error_logged = False
        self._last_connection_log = 0.0
        self._last_connection_message = None
        self._suppressed_connection_logs = 0
        self._loop = asyncio.new_event_loop()
        self._thread = threading.Thread(target=self._run_loop, name="nats-transport", daemon=True)
        self._thread.start()
        self._error_worker = None
        try:
            if on_error is not None:
                self._error_worker = self._worker(on_error, errors=True)
            self._wait(self._connect(), self.connect_timeout, "connect")
        except BaseException:
            try:
                self.close()
            except Exception:
                pass
            raise

    @property
    def is_connected(self):
        """Whether a live NATS session is currently established."""
        client = self._nc
        return (not self._closed and client is not None and client.is_connected
                and self._disconnected_at is None)

    @property
    def is_reconnecting(self):
        """Whether the NATS client is trying to restore an established session."""
        client = self._nc
        return (not self.is_closed and client is not None
                and (client.is_reconnecting or self._disconnected_at is not None))

    @property
    def is_closed(self):
        """Whether this transport or its NATS client has closed."""
        client = self._nc
        return self._closed or client is not None and client.is_closed

    @property
    def max_payload(self):
        """Current broker message-size limit, in bytes, including any framing."""
        client = self._nc
        return client.max_payload if client is not None else self._last_max_payload

    def subscribe(self, topic, callback):
        """Register a synchronous callback receiving bytes; wait for readiness."""
        if not _synchronous(callback):
            raise NatsTransportError("callback must be a synchronous callable")
        worker = self._worker(callback, topic=topic)
        try:
            self._wait(self._subscribe(topic, worker), self.operation_timeout, "subscribe")
        except BaseException:
            worker.stop()
            raise

    def unsubscribe(self, topic):
        """Stop this transport's subscriptions registered with this exact topic."""
        with self._state_lock:
            workers = [worker for worker in self._workers if not worker.errors and worker.topic == topic]
        if not workers:
            return
        deadline = time.monotonic() + self.operation_timeout
        for worker in workers:
            worker.stop()
        try:
            if not self.is_closed:
                self._wait(self._unsubscribe(workers), self.operation_timeout, "unsubscribe")
        finally:
            for worker in workers:
                if threading.current_thread() is not worker.thread:
                    worker.thread.join(max(0.0, deadline - time.monotonic()))

    def publish(self, topic, data, *, timeout=None):
        """Queue bytes locally, with an optional shorter per-call deadline."""
        self._queue(topic, data, timeout, live=False)

    def publish_live(self, topic, data, *, timeout=None):
        """Reject new work if the network loop already knows it is disconnected."""
        self._queue(topic, data, timeout, live=True)

    def _queue(self, topic, data, timeout, *, live):
        if not isinstance(data, bytes):
            raise NatsTransportError("data must be bytes")
        allowance = self._allowance(timeout)
        if live:
            self._require_connected("publish")
        deadline = time.monotonic() + allowance
        self._wait(self._publish(topic, data, deadline, live), allowance, "publish")

    def flush(self, timeout=None):
        """Wait for a server round trip covering preceding protocol traffic."""
        allowance = self._allowance(timeout)
        self._wait(self._round_trip(allowance, "flush"), allowance, "flush")

    def close(self):
        """Drain and stop within close_timeout; repeated calls are harmless.

        From a callback this initiates shutdown and returns, allowing that
        callback to finish. A later external close() waits for completion.
        """
        with self._state_lock:
            if self._finished.is_set():
                return
            first = not self._closed
            self._closed = True
            in_callback = any(threading.current_thread() is worker.thread for worker in self._workers)
        if in_callback or threading.current_thread() is self._thread:
            if first:
                threading.Thread(target=self._finish_close, name="nats-transport-close", daemon=True).start()
            return
        if first:
            self._finish_close()
        elif not self._finished.wait(self.close_timeout):
            raise NatsTransportTimeout("NATS shutdown is still in progress")
        if self._close_error is not None:
            # Each waiting caller gets its own traceback.
            error_type, detail = self._close_error
            raise error_type(detail, operation="close")

    def _allowance(self, timeout):
        return self.operation_timeout if timeout is None else min(
            self.operation_timeout, _seconds(timeout, "timeout")
        )

    def _worker(self, callback, *, errors=False, topic=None):
        with self._state_lock:
            if self._closed:
                raise NatsTransportError("NATS transport is closed")
            worker = _CallbackWorker(self, callback, errors=errors)
            worker.topic = topic
            worker.subscription = None
            self._workers.append(worker)
        return worker

    async def _connect(self):
        self._connect_task = asyncio.current_task()
        # Preserve a fast failure for an unreachable endpoint. Both this probe
        # and nats-py's connection share the single constructor deadline.
        # open_connection combines name lookup and TCP; do not pretend a timeout
        # identifies which of those failed, or resolve/substitute another host.
        try:
            _, writer = await asyncio.open_connection(self._host, self._port)
            writer.close()
            await writer.wait_closed()
        except OSError as exc:
            raise self._error("connect", exc) from None
        self._connect_stage = "NATS connection setup after the TCP check"
        self._nc = self._nats.NATS()
        self._publish_lock = asyncio.Lock()
        options = dict(self._options)
        options.setdefault("drain_timeout", self.close_timeout)
        hooks = {name: options.pop(name, None) for name in ("disconnected_cb", "reconnected_cb")}
        for name, hook in hooks.items():
            if hook is not None and not inspect.iscoroutinefunction(hook):
                raise NatsTransportError(f"{name} must be an async function")

        async def notify(name):
            # nats-py awaits these callbacks inside its reconnect task. An
            # observer failure must not stop or restart connection recovery.
            if hooks[name] is not None:
                try:
                    await hooks[name]()
                except Exception as exc:
                    await self._report_error(self._error(name, exc))

        async def disconnected():
            # Lost PONGs can trigger reconnect without an error callback.
            if self._connected_once and not self._closed:
                if self._disconnected_at is None:
                    self._disconnected_at = time.monotonic()
                if not self._connection_error_logged:
                    await self._report_error(ConnectionError("broker session lost"))
            await notify("disconnected_cb")

        async def reconnected():
            self._connection_restored()
            await notify("reconnected_cb")

        await self._nc.connect(
            self.server,
            connect_timeout=self.connect_timeout,
            error_cb=self._report_error,
            disconnected_cb=disconnected,
            reconnected_cb=reconnected,
            **options,
        )
        self._connected_once = True
        self._connect_task = None
        self._connection_restored()

    def _require_connected(self, operation):
        if not self.is_connected:
            raise NatsTransportError(f"Cannot {operation}: broker disconnected at {self._address}",
                                     operation=operation, stage="NATS connection")

    async def _publish(self, topic, data, deadline, live):
        # A delayed loop may start this coroutine before processing the
        # thread-safe cancellation sent by a caller that already timed out.
        async with self._publish_lock:
            if time.monotonic() >= deadline:
                raise FutureTimeout
            if live:
                self._require_connected("publish")
            await self._nc.publish(topic, data)

    async def _round_trip(self, allowance, operation):
        # The client writes PING directly, but queues SUB and PUB for its
        # flusher. Give earlier writes a chance to finish without newer
        # publishers refilling every batch. Never hold the lock for a PONG.
        async with self._publish_lock:
            self._require_connected(operation)
            delay = 0
            while self._nc.pending_data_size:
                await asyncio.sleep(delay)
                delay = 0.001
                self._require_connected(operation)
        # Client.flush() can fall back to a local write without a reader.
        await self._nc.rtt(timeout=allowance)
        self._require_connected(operation)

    async def _subscribe(self, topic, worker):
        async def receive(message):
            if worker.stopped.is_set():
                return
            future = self._loop.create_future()
            worker.put(message.data, future)
            await future

        try:
            self._require_connected("subscribe")
            if worker.stopped.is_set():
                raise NatsTransportError("Subscription removed during registration", operation="subscribe")
            worker.subscription = await self._nc.subscribe(
                topic, cb=receive,
                pending_msgs_limit=self._pending_msgs_limit,
                pending_bytes_limit=self._pending_bytes_limit,
            )
            if not worker.stopped.is_set():
                await self._round_trip(self.operation_timeout, "subscribe")
            if worker.stopped.is_set():
                raise NatsTransportError("Subscription removed during registration", operation="subscribe")
        except BaseException:
            try:
                await self._unsubscribe([worker])
            except Exception as exc:
                await self._report_error(self._error("unsubscribe", exc))
            raise

    async def _unsubscribe(self, workers):
        # Claim each subscription on its own loop so concurrent file cleanup
        # and cancellation cannot send two removals for the same handle.
        removals = []
        for worker in workers:
            subscription, worker.subscription = worker.subscription, None
            if subscription is not None and not self._nc.is_closed:
                removals.append(subscription.unsubscribe())
        # A failed UNSUB must not leave other callbacks registered for replay.
        results = await asyncio.gather(*removals, return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                raise result

    def _wait(self, coroutine, timeout, operation, *, closing=False):
        with self._state_lock:
            if (self._closed and not closing) or not self._thread.is_alive():
                coroutine.close()
                raise NatsTransportError("NATS transport is closed")
            if threading.current_thread() is self._thread:
                coroutine.close()
                raise NatsTransportError("blocking transport calls cannot run on the NATS event loop")
            future = asyncio.run_coroutine_threadsafe(coroutine, self._loop)
        try:
            return future.result(timeout=timeout)
        except (FutureTimeout, asyncio.TimeoutError):
            # Constructor failure always runs close(), which cancels the
            # handshake on its own loop. Stopped workers have no caller
            # left to retry removal, so unsubscribe also owns its cleanup.
            if operation not in {"connect", "unsubscribe"}:
                future.cancel()
            if operation == "connect":
                detail = (f"Broker connection timed out after {timeout:g}s: {self._address}. "
                          f"Stage: {self._connect_stage}.")
                if self._last_connect_error is not None:
                    detail += f" Last error: {self._last_connect_error}"
                raise NatsTransportTimeout(detail, operation=operation, stage=self._connect_stage) from None
            raise NatsTransportTimeout(f"{operation} exceeded {timeout:g}s for {self._address}",
                                       operation=operation) from None
        except NatsTransportError:
            raise
        except Exception as exc:
            raise self._error(operation, exc) from None
        except BaseException:
            future.cancel()
            raise

    def _error(self, operation, error):
        try:
            detail = " ".join(str(error).split())
        except Exception:
            detail = "could not format exception"
        detail = f"{type(error).__name__}: {detail}" if detail else type(error).__name__
        detail = detail.replace(self.server, self._address)
        if operation in {"connect", "connection"}:
            if isinstance(error, socket.gaierror):
                stage = "name lookup"
            elif isinstance(error, ssl.SSLError):
                stage = "TLS setup"
            elif isinstance(error, (ConnectionRefusedError, ConnectionResetError,
                                    ConnectionAbortedError, BrokenPipeError)):
                stage = "TCP connection"
            else:
                stage = self._connect_stage if not self._connected_once else "NATS connection"
            return NatsTransportError(f"Broker {stage} failed for {self._address}: {detail}",
                                      operation=operation, stage=stage)
        return NatsTransportError(f"NATS {operation} failed for {self._address}: {detail}",
                                  operation=operation)

    def _connection_restored(self):
        started, self._disconnected_at = self._disconnected_at, None
        if self._connection_error_logged:
            suffix = f" after {time.monotonic() - started:.3f}s" if started is not None else ""
            if self._suppressed_connection_logs:
                suffix += f" ({self._suppressed_connection_logs} repeated connection errors suppressed)"
            self._logger.info("Broker connection restored: %s%s", self._address, suffix)
        self._connection_error_logged = False
        self._last_connection_log = 0.0
        self._last_connection_message = None
        self._suppressed_connection_logs = 0

    async def _report_error(self, error):
        # Rate-limit repeated connection failures, not callback/slow-consumer
        # errors. Application hooks still receive every underlying event.
        connection_failure = isinstance(error, (
            OSError,
            TimeoutError,
            self._nats.errors.UnexpectedEOF,
            self._nats.errors.StaleConnectionError,
            self._nats.errors.NoServersError,
            self._nats.errors.ConnectionClosedError
        )) or (not isinstance(error, NatsTransportError)
               and (self._nc is None or not self._nc.is_connected))
        error = error if isinstance(error, NatsTransportError) else self._error(
            "connection" if connection_failure else "transport", error)
        if connection_failure:
            self._last_connect_error = error
            now = time.monotonic()
            if (not self._connection_error_logged or str(error) != self._last_connection_message
                    or now - self._last_connection_log >= 30):
                suffix = (f" ({self._suppressed_connection_logs} repeated connection errors suppressed)"
                          if self._suppressed_connection_logs else "")
                self._logger.error("%s%s", error, suffix)
                self._connection_error_logged = True
                self._last_connection_log = now
                self._last_connection_message = str(error)
                self._suppressed_connection_logs = 0
            else:
                self._suppressed_connection_logs += 1
        else:
            self._logger.error("%s", error)
        worker = self._error_worker
        if worker is not None:
            try:
                worker.put(error)
            except (queue.Full, NatsTransportError):
                self._logger.error("NATS error handler backlog is full or closed")

    async def _drain(self, allowance):
        task, self._connect_task = self._connect_task, None
        if task is not None and not task.done():
            # During a failed handshake nats-py marks the client closed,
            # then yields before closing its socket. Let that close run
            # before cancelling the remaining connection attempts.
            if self._nc is not None and self._nc.is_closed:
                await asyncio.sleep(0)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if self._nc is None or self._nc.is_closed:
            return
        if not self._nc.is_connected:
            pending = self._nc.pending_data_size
            try:
                await self._nc.close()
            except Exception as exc:
                if not pending:
                    raise
                raise NatsTransportError(
                    f"NATS close failed while disconnected from {self._address} with "
                    f"{pending} pending protocol bytes. Delivery is uncertain ({type(exc).__name__})",
                    operation="close",
                ) from None
            if pending:
                self._logger.warning("Closed while disconnected from %s with %d pending protocol bytes. "
                                     "Delivery is uncertain", self._address, pending)
            return
        try:
            await asyncio.wait_for(self._nc.drain(), allowance)
        finally:
            if not self._nc.is_closed:
                await self._nc.close()

    def _finish_close(self):
        deadline = time.monotonic() + self.close_timeout
        # Reserve part of the allowance for forced cleanup and thread joins.
        reserve = min(0.5, self.close_timeout / 4)
        try:
            self._wait(self._drain(self.close_timeout - 2 * reserve),
                       self.close_timeout - reserve, "close", closing=True)
        except Exception as exc:
            # A client traceback can retain the connection and subscriptions.
            kind = NatsTransportTimeout if isinstance(exc, NatsTransportTimeout) else NatsTransportError
            self._close_error = (kind, str(exc))
        finally:
            for worker in self._workers:
                worker.stop()
            if self._thread.is_alive():
                try:
                    self._loop.call_soon_threadsafe(self._loop.stop)
                except RuntimeError:
                    pass
                self._thread.join(max(0.0, deadline - time.monotonic()))
            for worker in self._workers:
                worker.thread.join(max(0.0, deadline - time.monotonic()))
            if self._thread.is_alive() or any(worker.thread.is_alive() for worker in self._workers):
                self._close_error = (NatsTransportTimeout,
                                     "NATS shutdown exceeded its allowance. A callback may still be running")
            if self._close_error is not None:
                self._logger.error("%s", self._close_error[1])
            with self._state_lock:
                self._workers.clear()
                self._error_worker = None
                self._finished.set()

    def _run_loop(self):
        asyncio.set_event_loop(self._loop)
        try:
            self._loop.run_forever()
        finally:
            async def cancel_pending():
                tasks = asyncio.all_tasks(self._loop) - {asyncio.current_task()}
                for task in tasks:
                    task.cancel()
                if tasks:
                    await asyncio.wait(tasks, timeout=min(0.1, self.close_timeout / 4))
            self._loop.run_until_complete(cancel_pending())
            self._loop.close()
            # A failed client close can leave subscriptions and payloads
            # attached. Preserve only the last public payload limit.
            if self._nc is not None:
                self._last_max_payload = self._nc.max_payload
                self._nc = None
            self._options.clear()
