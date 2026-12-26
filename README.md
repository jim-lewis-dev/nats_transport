# NATS Transport

A small synchronous Python transport for live communication between computers.
The runtime contains `nats_transport.py` and the optional `nats_file_transfer.py`, plus the `nats-py` dependency.
It sends bytes over Core NATS and has no dependency on Agent Messenger, Agent
Zero, Agent Two, or HINT. There is no JetStream or durable message storage.

## Layers and scope

| Layer | Responsibility |
| --- | --- |
| Your application, Agent Two, or HINT | Interpret JSON or commands and perform the work |
| Agent Messenger, when used | Named peers, the existing JSON envelope, request IDs, replies, and discovery |
| `NatsTransport` | Publish bytes, subscribe, report errors, and bound local waits |
| `nats-py` | NATS protocol, connection, buffering, and reconnection |
| NATS server | Route live messages by subject |

Keep Agent Messenger above this transport for existing agents and HINT. The
byte transport keeps the existing messaging contract. The optional file module
adds a dedicated binary range-transfer protocol, separate from application messages. A plain
application can use it directly and decide how to encode and process its bytes.
Receiving a command does not execute it automatically.

## Install and try it

Requires Python 3.8+, Git, and a running NATS server. The server runs independently
and is not included in this Python project.

```bash
git clone https://github.com/jim-lewis-dev/nats_transport.git
cd nats_transport
python3 -m venv .venv
. .venv/bin/activate
python -m pip install .
nats-server -a 127.0.0.1 -p 4222
```

Skip the `nats-server` command if a local broker is already running. Otherwise,
leave the server running. In another terminal, activate the environment and
start the listener before sending:

```bash
python examples/pubsub.py listen computers.desktop.commands
```

In a third terminal:

```bash
python examples/pubsub.py send computers.desktop.commands '{"command":"status"}' --json
python examples/pubsub.py send computers.desktop.commands 'hello'
```

For two computers, connect both clients to the same reachable broker. For
example, add `--server nats://broker.example.net:4222` to both commands,
replacing the example hostname with your broker's hostname or IP address. Bind
the server to its LAN interface and allow TCP port 4222 through the relevant firewall.
Use an authenticated server; use TLS or a trusted private network when traffic
can be observed. Only run command handlers for peers you authorize. The wrapper
handles transport; authorization and command validation belong to the server
configuration and your application.

## API

```python
import json
from nats_transport import NatsTransport, NatsTransportError, NatsTransportTimeout

transport = NatsTransport(
    "nats://127.0.0.1:4222",
    connect_timeout=5,
    operation_timeout=5,
    close_timeout=5,
)
try:
    transport.subscribe("computers.desktop.commands", lambda data: print(json.loads(data)))
    transport.publish("computers.laptop.commands", b'{"command":"status"}')
    transport.flush()
finally:
    transport.close()
```

| Call | Meaning |
| --- | --- |
| `NatsTransport(server, **options)` | Connect before returning; the default URL is `nats://127.0.0.1:4222` |
| `subscribe(topic, callback)` | Send a subscription for a synchronous `callback(bytes)` and wait for a broker round trip |
| `unsubscribe(topic)` | Remove subscriptions registered with this exact topic |
| `max_payload` | Broker-advertised maximum message size in bytes |
| `publish(topic, data, *, timeout=None)` | Queue a `bytes` message with an optional shorter local allowance |
| `publish_live(topic, data, *, timeout=None)` | Queue bytes only if the network loop sees an established session |
| `flush(timeout=None)` | Confirm a server round trip covering earlier protocol traffic |
| `close()` | Drain and stop within the configured shutdown allowance; repeated calls are harmless |
| `is_connected` | True while a NATS session is currently established |
| `is_reconnecting` | True while the client is trying to restore an established session |
| `is_closed` | True after the transport or its client has closed |

The connection properties are read-only snapshots. A running process is not
proof of a live broker connection, and a connection can change after a snapshot.
During recovery the wrapper waits for the client's reconnect callback before
reporting a restored session. An undetected network outage can still look
connected until the client misses enough PONGs. A successful subscription
round trip does not guarantee subject permissions. Check asynchronous errors
and verify critical routes with a harmless application request and reply.

`timeout` on `publish` is keyword-only. NATS wildcard subjects work for
subscriptions. The byte wrapper does not offer queue groups, multiple
initial server URLs, native request/reply, or async callbacks.

The original positional and keyword names are retained: `subscribe(topic,
callback)` and `publish(topic, data)`. The optional publication keyword is an
addition; the original two-argument call remains valid. The callback still gets
bytes. Internally, callbacks now run outside the network event loop. Direct
transport failures now raise `NatsTransportError`; updated Agent Messenger
translates those into its own `AgentMessengerError`.

`publish()` returning means the client accepted the message locally.
`publish_live()` checks for a known disconnection at the call site and again
on the network loop just before publication. Use it when queued offline
commands would be unsafe.
Both calls skip work that is already past its deadline when the loop first
gets to it. Once a message has reached the client, a timeout or connection
loss cannot guarantee that it will never arrive. Reconcile uncertain commands
before retrying them.
`flush()` confirms server communication, not receipt or processing by another
computer. To obtain an application answer, use Agent Messenger's existing
`request(peer, text, timeout=10)` / `respond(request_id, text)` calls. Its
`send(peer, text)` is one-way; JSON can be encoded as the existing string payload.

## Arbitrary files

```python
from nats_file_transfer import NatsFileTransfer

# Sender: share this JSON-serializable descriptor through your existing messages.
source_files = NatsFileTransfer(source_transport)
offer = source_files.offer_file("/path/to/model.safetensors")

# Receiver: choose the local destination; all data travels through Core NATS.
target_files = NatsFileTransfer(target_transport)
target_files.receive_file(offer, "/path/to/local/model.safetensors",
                          progress=lambda p: print(p.phase, p.received, p.total, p.detail))
source_files.revoke_file(offer)
# Close both file managers when finished. Their transports remain open.
```

Offers are capabilities for specific regular files, not directories or arbitrary
remote paths. Send descriptors only to authorized recipients. Names and file
contents are unrestricted; the receiver supplies its own destination.

Binary blocks adapt to both clients' broker and subscription limits, up to
8 MiB minus 4 KiB reserved for metadata. The normal 1 MiB broker limit works.
A broker administrator can set `max_payload: 8MB` in the existing server
configuration; this module does not change broker settings. No extra ports,
JetStream, cloud service, or new Python dependencies are needed.

Each received block and the completed file are checked with SHA-256. A completed
file is published atomically. A different existing destination requires
`overwrite=True` and remains untouched until its replacement verifies. An
identical existing file is verified and reused. The default `timeout=30` bounds
**time without received data**. Missing replies are retried at intervals of
one third of that timeout, bounded to 0.1 through 5 seconds. Reads and replies
use `publish_live()` to avoid queuing stale ranges during known outages.
An active receiver can resume after reconnection within its idle timeout.
Progress includes requesting, receiving,
waiting, verifying and complete phases, bytes received, total bytes and rate.

Pass `stopped=threading.Event()` to cancel. The receiver checks for cancellation
during verification and immediately before committing the destination.
Partial `.nats-*.part` files remain
beside the destination after cancellation or failure. Repeating the call resumes
those bytes; after a sender restart request a fresh descriptor for the same
content. A changed source or bad checksum is an explicit error, not a successful
copy. A full-file checksum failure resets the partial for the next attempt.

The sender must stay online and keep the offered file unchanged. Transfers are
bounded-memory range requests, not durable broker storage. Applications own job
recovery and final-save acknowledgment. File transfers and control messages can
share one transport. Give each file manager its own subject. File managers
release their subscriptions when closed. An error removing a temporary reply
subscription is logged by `nats_file_transfer` and preserves the copy outcome.
The file module has been exercised on Linux; Windows file publication has not
been validated.

## Deadlines

All three constructor timeouts default to five seconds and accept positive,
finite numbers of seconds up to Python's `threading.TIMEOUT_MAX`.

- `connect_timeout` bounds initial DNS/TCP/NATS connection waiting.
- `operation_timeout` bounds each subscribe, publish, or flush wait.
- `close_timeout` budgets draining, forced cleanup, and thread joins together.

For example, `operation_timeout=5` with `publish(..., timeout=0.4)` allows at
most 0.4 seconds of local waiting. A larger per-call timeout cannot extend the
configured default. Expiry raises `NatsTransportTimeout`, a subclass of
`NatsTransportError`, and cancels the queued coroutine. Cancellation cannot undo
traffic already sent. A timed-out unsubscribe leaves the removal running so a
stopped callback does not remain subscribed on reconnect. The wrapper does not
automatically retry timed-out publications.
Initial connection failure can add a brief cleanup interval.

Connection errors identify the broker and the observed stage. An explicit
name-lookup failure differs from a refused TCP connection or a TLS error.
A timeout during the initial TCP check is labeled **name lookup or TCP
connection**, because that check performs both. Later timeouts are labeled
**NATS connection setup after the TCP check**; the NATS client still performs
its own connection and handshake. The same overall deadline covers both.
Errors also expose optional `operation` and `stage` attributes for callers;
ordinary `NatsTransportError("message")` construction remains valid.

A hostname and its numeric IP address can take different resolver paths.
The transport does not substitute a cached address or contact an external
resolver. Local NATS communication requires a working LAN and broker, not an
internet connection. Configuring a reachable numeric address avoids hostname
lookup; keep that address stable in your network configuration.

[Agent Messenger](https://github.com/jim-lewis-dev/agent_messenger)'s request
timeout is a separate allowance for publication and waiting for the answer.
Messenger passes the remaining allowance into publication. Its envelope carries a
duration; each receiver uses its own monotonic clock. This does not require
synchronized clocks, and it is not a shared end-to-end timestamp. Transit time
is not subtracted from the receiver's duration.

Transport deadlines do not forcibly terminate your Python message handler.
Application code must enforce its own processing deadlines where needed.

## Callbacks, errors, and shutdown

Each subscription has one daemon callback thread. It processes messages in
order for that subscription; separate subscriptions can run concurrently.
Callbacks can publish, flush, or subscribe without blocking the networking
event loop. Async callbacks and callbacks returning awaitables are rejected.

Callback and connection errors are logged through Python's `nats_transport`
logger. Supply `on_error=lambda error: ...` for an additional synchronous error
hook running on its own thread. The hook can call transport operations. A
failing hook is logged; it is not recursively called. API failures raise
`NatsTransportError`. Credentials in the configured server URL are removed from
wrapper error messages; application exception text is otherwise preserved.
Repeated identical connection errors are logged at most once per 30 seconds,
with a suppressed count. A changed error is logged immediately. Recovery is
logged at INFO level with elapsed time since the observed disconnect when
available. The optional error hook has a bounded queue of 128 entries.
The async `disconnected_cb` and `reconnected_cb` hooks run on the network
loop. Keep them short. Ordinary exceptions from them are reported without
interrupting recovery.

Inbound backlog limits default to 1,024 messages and 8 MiB per subscription;
set `pending_msgs_limit` / `pending_bytes_limit` to change them. A slow consumer
can drop messages once these limits are reached, and the client reports that
error. Keep handlers short or enqueue work into your own bounded work queue.
The transport cannot bound queues created by Agent Messenger or your application.

An external `close()` drains and waits for shutdown. Calling it inside a
transport callback starts shutdown and returns so that callback can finish; a
later external `close()` waits for completion. If a callback keeps running past
the shutdown budget, close reports a timeout and stops the network loop. Python
cannot forcibly kill that callback; its daemon thread may finish later.
If the transport closes while disconnected with outgoing protocol bytes
pending, it logs the uncertainty or raises a close error. Check the recipient
before retrying a command whose delivery is unknown.

## Reconnection, authentication, and TLS

Core NATS provides live, at-most-once delivery. An offline recipient misses
messages; there is no stored replay. `nats-py` automatically reconnects and may
buffer outgoing messages temporarily in memory. That buffer is not durable and
may send messages after reconnection. The byte wrapper does not add retries,
deduplication, delivery acknowledgments, or authentication logic. The optional
file module retries immutable range reads and verifies received content.

Additional keyword options are passed to `nats-py` (except `servers` and
`error_cb`; use `server` and `on_error`). Examples:

```python
transport = NatsTransport(server, user="alice", password="secret",
                          reconnect_time_wait=1, max_reconnect_attempts=10)
```

```python
import ssl
context = ssl.create_default_context(cafile="server-ca.pem")
transport = NatsTransport("tls://server.example:4222", tls=context,
                          user_credentials="client.creds")
```

Certificate verification remains enabled. Configure the server's authentication,
TLS, and subject permissions separately. See the official
[NATS documentation](https://docs.nats.io/) and
[nats-py documentation](https://nats-io.github.io/nats.py/).

## Install in other projects

Use a package dependency in each application's Python environment. Direct
transport consumers depend on `nats-transport-wrapper`. Applications using
[Agent Messenger](https://github.com/jim-lewis-dev/agent_messenger) install
Messenger, which brings in the transport automatically.

When upgrading, run the consuming project's compatibility tests. Install the
tested versions on each deployment host. The broker runs independently and
is installed separately.

Keep one installed implementation of each library. A project-local
`nats_transport.py` shadows the installed module, so copying this source file
into consumers defeats the package dependency. If the transport contract changes,
coordinate the dependency update with its callers.

## Tests and development

```bash
python -m unittest -v
# If the executable is elsewhere:
NATS_SERVER_BIN=/path/to/nats-server REQUIRE_NATS_SERVER=1 python -m unittest -v
```

Tests use isolated real servers and cover bytes and ordering, readiness,
callback re-entry, error reporting, backlog overflow, connection and operation
timeouts, shutdown, reconnect, authentication, and verified TLS. Tests requiring
a server skip when none is installed; CI requires the server. The certificate
test also needs `openssl`. File tests cover binary and empty files, 8 MiB payloads,
concurrent transfers, cancellation, endpoint restart/resume, broker restart, source
mutation, expired offers and preservation of existing destinations.

The package requires `nats-py>=2.17`. A PONG arriving after a local
timeout can stop the reader in 2.15.0 and 2.16.0 while the client still
reports a connected session. The regression test pauses a temporary broker,
then verifies fresh delivery and another round trip after it resumes.
The CI workflow tests the latest compatible release with
Python 3.8, 3.10, 3.12, and 3.14. Update any older application client pins
when adopting this transport.

The distribution name is `nats-transport-wrapper`; the Python import is
`nats_transport`. Source and issue tracking are in
[jim-lewis-dev/nats_transport](https://github.com/jim-lewis-dev/nats_transport).
See [design and behavior notes](REVIEW.md) for the transport's boundaries.

The code is available under the MIT license. Copyright (c) 2026 Jim Lewis.
See `LICENSE` for the complete terms.
