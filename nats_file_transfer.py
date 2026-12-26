"""Verified, resumable file copies over an existing Core NATS transport.

Files are offered explicitly. A receiver chooses its own destination; a remote
peer cannot select local paths. Core NATS carries the binary blocks directly.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import logging
import os
from pathlib import Path
import queue
import re
import stat
import struct
import threading
import time
import uuid

from nats_transport import NatsTransportError, NatsTransportTimeout, _seconds


MAX_BLOCK = 8 * 1024 * 1024
HEADER_SPACE = 4096
MAGIC = b"NFT1"
PROTOCOL = "nats-file-v1"


class NatsFileTransferError(NatsTransportError):
    """A file offer, local file, remote read, or integrity check failed."""


class NatsFileTransferCancelled(NatsFileTransferError):
    """The caller cancelled a file copy; partial data is retained."""


@dataclass(frozen=True)
class FileProgress:
    name: str
    phase: str
    received: int
    total: int
    bytes_per_second: float
    detail: str = ""


def _fingerprint(info):
    return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def _sha(stream, check_cancelled=None):
    result = hashlib.sha256()
    while True:
        if check_cancelled is not None:
            check_cancelled()
        block = stream.read(1024 * 1024)
        if not block:
            break
        result.update(block)
    return result.hexdigest()


def _subject(value):
    if not isinstance(value, str) or not value or len(value) > 512 or any(
            not part or re.fullmatch(r"[A-Za-z0-9_-]+", part) is None for part in value.split(".")):
        raise NatsFileTransferError("File transfer subjects must contain dot-separated letters, digits, underscores or hyphens")
    return value


def _frame(header, data=b""):
    encoded = json.dumps(header, separators=(",", ":")).encode("utf-8")
    if len(encoded) + 6 > HEADER_SPACE:
        raise NatsFileTransferError("File transfer header is too large")
    return MAGIC + struct.pack("!H", len(encoded)) + encoded + data


def _unframe(data):
    if len(data) < 6 or data[:4] != MAGIC:
        raise NatsFileTransferError("Invalid file transfer response")
    length = struct.unpack("!H", data[4:6])[0]
    if length + 6 > HEADER_SPACE or length + 6 > len(data):
        raise NatsFileTransferError("Invalid file transfer header")
    header = json.loads(data[6:6 + length])
    if not isinstance(header, dict):
        raise NatsFileTransferError("Invalid file transfer header")
    return header, data[6 + length:]


def _lock(stream):
    try:
        if os.name == "nt":
            import msvcrt
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as error:
        raise NatsFileTransferError("Another process is already receiving this file") from error


def _sync_directory(path):
    if os.name != "nt":
        descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


class NatsFileTransfer:
    """Offer and receive arbitrary files using an existing NatsTransport.

    Descriptors are JSON-serializable capabilities: pass them only to authorized
    recipients, for example in an Agent Messenger reply. Owning a descriptor
    grants read access to that offered file, subject to the broker's permissions.
    Closing this object revokes its offers but leaves the transport open.
    """

    def __init__(self, transport, subject=None):
        self.transport = transport
        self.subject = _subject(subject or "files." + uuid.uuid4().hex)
        self._lock = threading.RLock()
        self._offers = {}
        self._paths = {}
        self._receivers = set()
        self._closed = threading.Event()
        transport.subscribe(self.subject, self._serve)

    def _block_limit(self):
        # Leave room for protocol metadata in both the broker and subscription.
        limit = min(MAX_BLOCK, self.transport.max_payload, self.transport._pending_bytes_limit) - HEADER_SPACE
        if limit < 1:
            raise NatsFileTransferError("Broker or subscription payload limit is too small for file transfer")
        return limit

    def offer_file(self, path, *, sha256=None):
        """Expose one regular file and return its descriptor.

        A caller with an already verified digest can supply sha256 to avoid
        hashing a large unchanged file again. The receiver always verifies it.
        """
        if self._closed.is_set():
            raise NatsFileTransferError("File transfer service is closed")
        path = Path(path).expanduser().resolve()
        with path.open("rb") as stream:
            before = os.fstat(stream.fileno())
            if not stat.S_ISREG(before.st_mode):
                raise NatsFileTransferError("Only regular files can be offered")
            fingerprint = _fingerprint(before)
            with self._lock:
                previous = self._paths.get((path, fingerprint))
                if previous is not None:
                    descriptor = self._offers[previous][2]
                    if sha256 is None or sha256 == descriptor["sha256"]:
                        return dict(descriptor)
            if sha256 is None:
                sha256 = _sha(stream)
            if not isinstance(sha256, str) or re.fullmatch(r"[0-9a-f]{64}", sha256) is None:
                raise NatsFileTransferError("sha256 must be a lowercase SHA-256 hex digest")
            if _fingerprint(os.fstat(stream.fileno())) != fingerprint or _fingerprint(path.stat()) != fingerprint:
                raise NatsFileTransferError("Source file changed while preparing its offer")
        descriptor = {"protocol": PROTOCOL, "subject": self.subject, "id": uuid.uuid4().hex,
                      "name": path.name, "size": before.st_size, "sha256": sha256,
                      "block_size": self._block_limit()}
        with self._lock:
            if self._closed.is_set():
                raise NatsFileTransferError("File transfer service is closed")
            self._offers[descriptor["id"]] = (path, fingerprint, descriptor)
            self._paths[path, fingerprint] = descriptor["id"]
        return dict(descriptor)

    def revoke_file(self, descriptor):
        """Stop serving an offer. This does not delete the source file."""
        with self._lock:
            entry = self._offers.pop(descriptor["id"], None)
            if entry and self._paths.get(entry[:2]) == descriptor["id"]:
                del self._paths[entry[:2]]

    def _serve(self, data):
        if len(data) > HEADER_SPACE:
            return
        try:
            request = json.loads(data)
            reply = _subject(request["reply"])
            request_id = request["request"]
        except (KeyError, TypeError, ValueError, RecursionError, NatsFileTransferError):
            return
        if not isinstance(request_id, str) or re.fullmatch(r"[0-9a-f]{32}", request_id) is None:
            return
        try:
            if request.get("protocol") != PROTOCOL or self._closed.is_set():
                raise NatsFileTransferError("Incompatible or closed file service")
            with self._lock:
                entry = self._offers.get(request["id"])
            if entry is None:
                raise NatsFileTransferError("File offer is no longer available; request a fresh offer from its source")
            path, fingerprint, descriptor = entry
            offset, length = request["offset"], request["length"]
            if type(offset) is not int or type(length) is not int or not 0 <= offset <= descriptor["size"] or length < 1:
                raise NatsFileTransferError("Invalid file range")
            length = min(length, self._block_limit(), descriptor["size"] - offset)
            with path.open("rb") as stream:
                if _fingerprint(os.fstat(stream.fileno())) != fingerprint:
                    raise NatsFileTransferError("Offered source file changed; request a fresh offer")
                stream.seek(offset)
                block = stream.read(length)
                if len(block) != length or _fingerprint(os.fstat(stream.fileno())) != fingerprint:
                    raise NatsFileTransferError("Offered source file changed during transfer")
            response = _frame({"request": request_id, "offset": offset,
                               "sha256": hashlib.sha256(block).hexdigest()}, block)
        except NatsFileTransferError as error:
            response = _frame({"request": request_id, "error": str(error)})
        except (KeyError, TypeError):
            response = _frame({"request": request_id, "error": "Invalid file request"})
        except OSError as error:
            # OSError text can include the sender's full local path.
            response = _frame({"request": request_id, "error": f"Source read failed ({type(error).__name__})"})
        try:
            self.transport.publish_live(reply, response)
        except NatsTransportError:
            # The receiver owns retry deadlines and reports connection state.
            # Lost replies are safe: every read names an immutable byte range.
            return

    def receive_file(self, descriptor, destination, *, progress=None, stopped=None,
                     timeout=30, block_size=MAX_BLOCK, overwrite=False):
        """Copy and verify a file, resuming a retained partial after interruption.

        timeout bounds a period with no successfully received data, not total
        transfer time. A progress callback receives FileProgress snapshots.
        An existing different destination requires overwrite=True and remains
        intact until the replacement is fully verified. Returns the final Path.
        """
        timeout = _seconds(timeout, "file transfer timeout")
        if type(block_size) is not int or block_size < 1:
            raise NatsFileTransferError("block_size must be a positive integer")
        if not isinstance(descriptor, dict) or descriptor.get("protocol") != PROTOCOL:
            raise NatsFileTransferError("Invalid file offer protocol")
        offer = dict(descriptor)
        subject = _subject(offer.get("subject"))
        if (not isinstance(offer.get("id"), str) or re.fullmatch(r"[0-9a-f]{32}", offer["id"]) is None
                or type(offer.get("size")) is not int or offer["size"] < 0
                or not isinstance(offer.get("sha256"), str) or re.fullmatch(r"[0-9a-f]{64}", offer["sha256"]) is None
                or type(offer.get("block_size")) is not int or offer["block_size"] < 1):
            raise NatsFileTransferError("Invalid file offer metadata")
        destination = Path(destination).expanduser().absolute()
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination_id = hashlib.sha256(destination.name.encode()).hexdigest()[:16]
        partial = destination.with_name(".nats-" + destination_id + "-" + offer["sha256"][:16] + ".part")
        size, received, started, initial = offer["size"], 0, time.monotonic(), 0
        def cancelled():
            if self._closed.is_set() or (stopped is not None and stopped.is_set()):
                raise NatsFileTransferCancelled(f"Transfer cancelled for {destination.name}; partial file retained")
        def report(phase, detail=""):
            if progress:
                elapsed = time.monotonic() - started
                progress(FileProgress(destination.name, phase, received, size,
                                      max(0, received - initial) / elapsed if elapsed else 0, detail))
        cancelled()
        report("checking")
        cancelled()
        if destination.is_symlink():
            raise NatsFileTransferError("Refusing a symlink at the destination")
        if destination.exists():
            with destination.open("rb") as stream:
                if os.fstat(stream.fileno()).st_size == size and _sha(stream, cancelled) == offer["sha256"]:
                    cancelled()
                    received = size
                    report("complete", "already verified locally")
                    return destination
            if not overwrite:
                raise NatsFileTransferError("Destination exists with different contents; pass overwrite=True to replace it")
        pending = None
        reply = self.subject + ".reply." + uuid.uuid4().hex
        def response(data):
            current = pending
            if current is None:
                return
            request_id, inbox = current
            try:
                header, block = _unframe(data)
                if header.get("request") == request_id:
                    inbox.put_nowait((header, block))
            except (NatsFileTransferError, ValueError, RecursionError, queue.Full):
                return
        with self._lock:
            cancelled()
            self.transport.subscribe(reply, response)
            self._receivers.add(reply)
        try:
            flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_NOFOLLOW", 0)
            descriptor_fd = os.open(partial, flags, 0o600)
            with os.fdopen(descriptor_fd, "r+b") as output:
                _lock(output)
                info = os.fstat(output.fileno())
                if not stat.S_ISREG(info.st_mode):
                    raise NatsFileTransferError("Partial destination must be a regular file")
                if info.st_nlink != 1:
                    raise NatsFileTransferError("Refusing a partial file with other hard links")
                received = info.st_size
                if received > size:
                    output.truncate(0)
                    received = 0
                initial = received
                started = last_data = time.monotonic()
                output.seek(received)
                report("requesting", "resuming partial copy" if received else "waiting for first data")
                last_error = "no reply from file source"
                request_range = None
                retry_delay = min(5, max(0.1, timeout / 3))
                while received < size:
                    cancelled()
                    remaining = last_data + timeout - time.monotonic()
                    if remaining <= 0:
                        raise NatsTransportTimeout(f"File transfer stalled for {timeout:g}s at {received}/{size} bytes "
                                                   f"from {subject}: {last_error}. Partial file retained for retry")
                    if self.transport.is_closed:
                        raise NatsFileTransferError("File transport closed. Partial file retained for retry")
                    if not self.transport.is_connected:
                        last_error = "broker disconnected; waiting for reconnection"
                        report("waiting", last_error)
                        while not self.transport.is_connected and not self.transport.is_closed:
                            remaining = last_data + timeout - time.monotonic()
                            if remaining <= 0:
                                break
                            self._closed.wait(min(0.1, remaining))
                            cancelled()
                        continue
                    length = min(block_size, offer["block_size"], self._block_limit(), size - received)
                    if request_range != (received, length):
                        # One mailbox per immutable range. A late callback
                        # cannot place a duplicate in the next range's queue.
                        pending = (uuid.uuid4().hex, queue.Queue(maxsize=1))
                        request_range = (received, length)
                    request_id, inbox = pending
                    request = {"protocol": PROTOCOL, "id": offer["id"], "reply": reply,
                               "request": request_id, "offset": received, "length": length}
                    try:
                        self.transport.publish_live(subject, json.dumps(request).encode(), timeout=min(2, remaining))
                        last_error = "no reply from file source"
                    except NatsTransportError as error:
                        last_error = str(error)
                    deadline = min(last_data + timeout, time.monotonic() + retry_delay)
                    result = None
                    while time.monotonic() < deadline:
                        cancelled()
                        try:
                            result = inbox.get(timeout=min(0.1, max(0, deadline - time.monotonic())))
                            break
                        except queue.Empty:
                            if not self.transport.is_connected:
                                break
                    if result is None:
                        if not self.transport.is_connected:
                            last_error = "broker disconnected; waiting for reconnection"
                        report("waiting", last_error)
                        continue
                    header, block = result
                    if "error" in header:
                        raise NatsFileTransferError(f"File source {subject}: {header['error']}")
                    if (header.get("offset") != received or not 0 < len(block) <= length
                            or hashlib.sha256(block).hexdigest() != header.get("sha256")):
                        raise NatsFileTransferError("File block failed offset, length or checksum verification")
                    output.write(block)
                    output.flush()
                    received += len(block)
                    last_data = time.monotonic()
                    report("receiving")
                cancelled()
                report("verifying")
                output.flush()
                output.seek(0)
                if _sha(output, cancelled) != offer["sha256"]:
                    output.seek(0)
                    output.truncate(0)
                    raise NatsFileTransferError("Complete file SHA-256 verification failed; partial reset for a fresh retry")
                os.fsync(output.fileno())
                cancelled()
                if overwrite:
                    os.replace(partial, destination)
                else:
                    # Atomic publication without overwriting a file created by
                    # another process while this transfer was in progress.
                    os.link(partial, destination)
                    partial.unlink()
                _sync_directory(destination.parent)
            report("complete")
            return destination
        finally:
            pending = None
            try:
                self.transport.unsubscribe(reply)
            except NatsTransportError as error:
                # Preserve the copy outcome, including a successful atomic
                # publication. Cleanup errors must not suggest copying again.
                logging.getLogger(__name__).error("File reply cleanup failed: %s", error)
            finally:
                with self._lock:
                    self._receivers.discard(reply)

    def close(self):
        """Revoke offers, cancel active receives, and release subscriptions."""
        with self._lock:
            if self._closed.is_set():
                return
            self._closed.set()
            self._offers.clear()
            self._paths.clear()
            receivers = list(self._receivers)
        first_error = None
        for subject in [self.subject, *receivers]:
            try:
                self.transport.unsubscribe(subject)
            except NatsTransportError as error:
                if first_error is None:
                    first_error = error
        if first_error is not None:
            raise first_error
