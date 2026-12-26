"""Real Core NATS file transfer, integrity, restart and resume coverage."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from nats_transport import NatsTransport, NatsTransportError, NatsTransportTimeout
from nats_file_transfer import NatsFileTransfer, NatsFileTransferCancelled, NatsFileTransferError, MAX_BLOCK, HEADER_SPACE
from test_nats_transport import NatsServer


class FileTransferTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.server = NatsServer().start()
        self.addCleanup(self.server.stop)
        self.source = self.files()
        self.receiver = self.files()

    def files(self):
        transport = NatsTransport(self.server.url, reconnect_time_wait=0.1, max_reconnect_attempts=-1)
        self.addCleanup(transport.close)
        files = NatsFileTransfer(transport)
        self.addCleanup(files.close)
        return files

    def source_file(self, name="source.bin", size=4 * 1024 * 1024 + 17):
        path = self.root / name
        block = os.urandom(min(size, 1024 * 1024))
        with path.open("wb") as stream:
            remaining = size
            while remaining:
                data = block[:remaining]
                stream.write(data)
                remaining -= len(data)
        return path

    def test_binary_empty_and_concurrent_files_use_existing_transport(self):
        sources = [self.source_file("binary.bin"), self.source_file("empty", 0), self.source_file("small", 7)]
        offered = [self.source.offer_file(path) for path in sources]
        self.assertEqual(self.source.offer_file(sources[0]), offered[0])
        self.assertLess(offered[0]["block_size"], 1024 * 1024)
        original_workers = len(self.receiver.transport._workers)
        with ThreadPoolExecutor(max_workers=3) as pool:
            copies = list(pool.map(lambda offer: self.receiver.receive_file(offer, self.root / (offer["name"] + ".copy")), offered))
        for source, copy in zip(sources, copies):
            self.assertEqual(source.read_bytes(), copy.read_bytes())
        self.assertEqual(len(self.receiver.transport._workers), original_workers)
        self.assertFalse(list(self.root.glob(".nats-*.part")))
        self.assertTrue(self.receiver.transport.is_connected)

    def test_eight_mebibyte_broker_uses_large_binary_blocks(self):
        self.source.close()
        self.source.transport.close()
        self.receiver.close()
        self.receiver.transport.close()
        self.server.stop()
        config = self.root / "broker.conf"
        config.write_text("max_payload: 8MB\nmax_pending: 64MB\n")
        self.server.options = ("-c", str(config))
        self.server.start()
        self.source, self.receiver = self.files(), self.files()
        source = self.source_file(size=20 * 1024 * 1024 + 29)
        offer = self.source.offer_file(source)
        self.assertEqual(self.source.transport.max_payload, MAX_BLOCK)
        self.assertEqual(offer["block_size"], MAX_BLOCK - HEADER_SPACE)
        progress = []
        target = self.receiver.receive_file(offer, self.root / "large.copy", progress=progress.append)
        increments = [step.received for step in progress if step.phase == "receiving"]
        self.assertEqual(increments[0], MAX_BLOCK - HEADER_SPACE)
        self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_cancel_then_restart_both_endpoints_resumes_partial(self):
        source = self.source_file(size=12 * 1024 * 1024)
        offer = self.source.offer_file(source)
        target = self.root / "resumed.copy"
        stop = threading.Event()
        first = []
        def interrupt(step):
            first.append(step)
            if step.phase == "receiving" and step.received >= 2 * 1024 * 1024:
                stop.set()
        with self.assertRaises(NatsFileTransferCancelled):
            self.receiver.receive_file(offer, target, stopped=stop, progress=interrupt)
        partial = next(self.root.glob(".nats-*.part"))
        retained = partial.stat().st_size
        self.assertGreater(retained, 0)
        self.assertFalse(target.exists())
        self.source.close()
        self.source.transport.close()
        self.receiver.close()
        self.receiver.transport.close()
        self.source, self.receiver = self.files(), self.files()
        fresh = self.source.offer_file(source)
        self.assertNotEqual(fresh["id"], offer["id"])
        progress = []
        self.receiver.receive_file(fresh, target, progress=progress.append)
        self.assertEqual(next(step.received for step in progress if step.phase == "requesting"), retained)
        self.assertEqual(target.read_bytes(), source.read_bytes())
        self.assertFalse(partial.exists())

    def test_broker_restart_during_copy_recovers(self):
        source = self.source_file(size=8 * 1024 * 1024)
        restarted = []
        def interrupt(step):
            if not restarted and step.phase == "receiving" and step.received:
                restarted.append(True)
                self.server.stop()
                timer = threading.Timer(0.4, self.server.start)
                timer.start()
                self.addCleanup(timer.join)
        target = self.receiver.receive_file(self.source.offer_file(source), self.root / "broker.copy", progress=interrupt, timeout=15)
        self.assertTrue(restarted)
        self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_unknown_source_times_out_with_received_count_and_retains_partial(self):
        source = self.source_file()
        offer = self.source.offer_file(source)
        self.source.close()
        with self.assertRaises(NatsTransportTimeout) as error:
            self.receiver.receive_file(offer, self.root / "missing.copy", timeout=0.3)
        self.assertIn("0/", str(error.exception))
        self.assertIn(offer["subject"], str(error.exception))
        self.assertIn("Partial file retained", str(error.exception))

    def test_missing_reply_is_retried_inside_a_short_idle_timeout(self):
        source = self.source_file(size=17)
        offer = self.source.offer_file(source)
        requests = []
        publish = self.receiver.transport._nc.publish

        async def lose_first_request(topic, data):
            requests.append(json.loads(data))
            if len(requests) > 1:
                await publish(topic, data)

        with patch.object(self.receiver.transport._nc, "publish", lose_first_request):
            target = self.receiver.receive_file(offer, self.root / "retry.copy", timeout=1)
        self.assertGreaterEqual(len(requests), 2)
        self.assertEqual(requests[0], requests[1])
        self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_source_read_failure_does_not_publish_local_paths(self):
        source = self.source_file(size=17)
        offer = self.source.offer_file(source)
        source.unlink()
        with self.assertRaisesRegex(NatsFileTransferError, "FileNotFoundError") as error:
            self.receiver.receive_file(offer, self.root / "gone.copy", timeout=1)
        self.assertNotIn(str(source), str(error.exception))

    def test_transport_shutdown_ends_a_receive_with_a_partial_file(self):
        source = self.source_file(size=1024)
        offer = self.source.offer_file(source)
        target = self.root / "closed.copy"

        def interrupt(step):
            if step.phase == "receiving":
                self.receiver.transport.close()

        with self.assertRaisesRegex(NatsFileTransferError, "transport closed"):
            self.receiver.receive_file(offer, target, progress=interrupt, block_size=512, timeout=1)
        self.assertEqual(next(self.root.glob(".nats-*.part")).stat().st_size, 512)
        self.assertFalse(target.exists())

    def test_cancel_during_verification_preserves_destination_and_resumes(self):
        source = self.source_file(size=17)
        offer = self.source.offer_file(source)
        target = self.root / "old.copy"
        target.write_bytes(b"keep this")
        stop = threading.Event()

        def cancel(step):
            if step.phase == "verifying":
                stop.set()

        with self.assertRaises(NatsFileTransferCancelled):
            self.receiver.receive_file(offer, target, stopped=stop, progress=cancel, overwrite=True)
        self.assertEqual(target.read_bytes(), b"keep this")
        self.assertEqual(next(self.root.glob(".nats-*.part")).read_bytes(), source.read_bytes())
        self.source.close()
        self.receiver.receive_file(offer, target, timeout=0.5, overwrite=True)
        self.assertEqual(target.read_bytes(), source.read_bytes())

    def test_close_attempts_all_subscriptions_even_if_one_fails(self):
        def close(step):
            if step.phase == "requesting":
                with self.assertRaisesRegex(NatsTransportError, "first cleanup failed"):
                    self.receiver.close()
                self.assertFalse(self.receiver.transport._nc._subs)

        calls = []
        unsubscribe = self.receiver.transport.unsubscribe

        def fail_first(topic):
            calls.append(topic)
            unsubscribe(topic)
            if len(calls) == 1:
                raise NatsTransportError("first cleanup failed")

        offer = self.source.offer_file(self.source_file(size=17))
        with patch.object(self.receiver.transport, "unsubscribe", fail_first):
            with self.assertRaises(NatsFileTransferCancelled):
                self.receiver.receive_file(offer, self.root / "close.copy", progress=close)
        self.assertEqual(calls[0], self.receiver.subject)
        self.assertTrue(calls[1].startswith(self.receiver.subject + ".reply."))
        self.assertFalse(self.receiver.transport._nc._subs)

    def test_partial_cannot_modify_another_file_through_a_hard_link(self):
        source = self.source_file(size=17)
        offer = self.source.offer_file(source)
        target = self.root / "existing.copy"
        target.write_bytes(b"retain these original contents")
        name_id = hashlib.sha256(target.name.encode()).hexdigest()[:16]
        partial = target.with_name(f".nats-{name_id}-{offer['sha256'][:16]}.part")
        os.link(target, partial)
        with self.assertRaisesRegex(NatsFileTransferError, "link"):
            self.receiver.receive_file(offer, target, overwrite=True)
        self.assertEqual(target.read_bytes(), b"retain these original contents")

    def test_cleanup_failure_does_not_replace_the_transfer_error(self):
        offer = self.source.offer_file(self.source_file(size=17))
        self.source.revoke_file(offer)
        unsubscribe = self.receiver.transport.unsubscribe

        def failing_cleanup(topic):
            unsubscribe(topic)
            raise NatsTransportError("cleanup failed")

        with patch.object(self.receiver.transport, "unsubscribe", failing_cleanup):
            with self.assertLogs("nats_file_transfer", level="ERROR"):
                with self.assertRaisesRegex(NatsFileTransferError, "no longer available"):
                    self.receiver.receive_file(offer, self.root / "expired.copy")

    def test_checksum_failure_preserves_existing_destination(self):
        source = self.source_file()
        offer = self.source.offer_file(source, sha256="a" * 64)
        target = self.root / "existing.bin"
        target.write_bytes(b"keep the previous file")
        with self.assertRaisesRegex(NatsFileTransferError, "SHA-256"):
            self.receiver.receive_file(offer, target, overwrite=True)
        self.assertEqual(target.read_bytes(), b"keep the previous file")
        self.assertEqual(next(self.root.glob(".nats-*.part")).stat().st_size, 0)

    def test_changed_or_revoked_source_fails_without_publishing_destination(self):
        source = self.source_file()
        offer = self.source.offer_file(source)
        source.write_bytes(b"changed")
        target = self.root / "changed.copy"
        with self.assertRaisesRegex(NatsFileTransferError, "source file changed"):
            self.receiver.receive_file(offer, target)
        self.assertFalse(target.exists())
        fresh = self.source.offer_file(source)
        self.source.revoke_file(fresh)
        with self.assertRaisesRegex(NatsFileTransferError, "no longer available"):
            self.receiver.receive_file(fresh, target)

    def test_existing_identical_file_is_reused_and_other_file_needs_overwrite(self):
        source = self.source_file(size=100)
        offer = self.source.offer_file(source)
        target = self.receiver.receive_file(offer, self.root / "existing.copy")
        self.source.close()
        progress = []
        self.receiver.receive_file(offer, target, progress=progress.append)
        self.assertEqual(progress[-1].detail, "already verified locally")
        target.write_bytes(b"different")
        with self.assertRaisesRegex(NatsFileTransferError, "overwrite=True"):
            self.receiver.receive_file(offer, target)
        self.assertEqual(target.read_bytes(), b"different")


if __name__ == "__main__":
    unittest.main()
