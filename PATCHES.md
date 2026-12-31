# Runtime-controlled transport and bounded delivery

The controlled codec pin uses amq-protocol 10.9.0 with the retained
mixed-container receive depth and credential storage policy. The supplied
driver, parsing and connection-open regression selections exercise that edge.
Release 10.9.0 `gen_frame` refuses a frame that breaks the channel rules, so
the `supplied_driver`, `remote_close_observer` and `connection_close`
fixtures encode a misrouted peer frame on an accepted channel and class and
then write the channel and class they test into the frame. Receive parsing
and lapin's handling are unchanged.

The fork's Cargo.lock selects the same codec revision. `cargo update -p
amq-protocol` moved only the codec closure: tcp-stream 0.34.19,
rustls-connector 0.23.12, rustls 0.23.48, url 2.5.9 and their new
dependencies. rustls-webpki 0.103.16 and webpki-root-certs 1.0.10 stay at the
#312 floors below. The codec and tcp-stream require Rust 1.91 and 1.89, so
`rust-version` is 1.91.0. The #312 section's `83c33d2` codec pin is
historical. Regression: the locked Tokio suite on this tree, except the four
broker-binary targets.

Upstream: https://github.com/amqp-rs/lapin, tag v4.11.0,
base `0dc84fc1f6736817b75f7699e18ea2b08d3ed45f`.
Boundless patches are maintained on `boundless`; original upstream history is retained.

The existing connector, parser, channel state, content assembly, confirms,
transactions and recovery engine remain the only protocol implementation.

- Supplied streams and caller-controlled reconnect connectors return a physical
  driver owner before the handshake is polled. Explicit asynchronous auth is
  required; token refresh and implicit connection/channel/consumer cleanup are
  disabled for these entry points. Normal upstream entry points keep their policy.
- Stop wakes physical I/O, cancels scoped RPC/auth/heartbeat work, and join waits
  for the I/O thread and owned resources. Wakeup notifications coalesce in one slot.
- ReceiveLimits checks advertised frame/body sizes before body allocation and
  reserves aggregate message bytes/count until Delivery/Get/Return values drop.
  A body or ordinary event without room pauses reading. A full event queue
  can omit an Error notice. Internal RPC queue overflow still fails closed.
- Boundless disables Registry collection with `with_topology_collection(false)`;
  its journal owns structural restoration. Consumer payload queues retain native
  delivery reservations. Upstream automatic recovery remains opt-in and unchanged.
- The caller bounds supplied connector attempts. Pending publications and
  transactions are never replayed. Channel generation invalidation is synchronized
  with frame admission; stale acknowledgement/publication handles cannot enqueue work.
- The existing amq-protocol parser fork bounds recursive field values to 16
  containers and erases LongString allocations on drop. Transport buffers are
  erased on consume/reset/drop. Logs exclude payloads/auth frames; error Display
  excludes untrusted auth-provider and peer text. Explicit error kind access
  preserves protocol response facts for the embedding application's result path.

Validated on macOS, no default features, `tokio`:

```
cargo test --no-default-features --features tokio --lib \
  --test supplied_driver --test connection_retry
cargo clippy --no-default-features --features tokio --lib \
  --test supplied_driver --test connection_retry -- -D warnings
```

26 tests passed (15 unit, 8 supplied-driver, 3 retry/half-close); Clippy passed.
The embedding IMAPipe tests additionally exercise independent wire peers and an
isolated RabbitMQ 4.3.5 process. Their exact matrix belongs to IMAPipe's design
and acceptance documents; these fork tests do not claim other-platform acceptance.

## This client's own protocol closes (`ErrorKind::ProtocolViolation`)

lapin reported both a Channel.Close or Connection.Close the broker sent and a
close lapin sent itself, because the broker broke the protocol, as
`ErrorKind::ProtocolError`. A caller could not tell the broker's refusal from
lapin's verdict on the broker. lapin's three own closes (a connection frame on
a channel, invalid content and an acknowledgement for a delivery tag nothing
was published with) now return `ErrorKind::ProtocolViolation` carrying the
close lapin sent; a received close stays `ProtocolError`, and `is_amqp_error`
still means only that. Recovery treats both as before. Regression:
`cargo test --no-default-features --features tokio --lib a_close_for_the_brokers_violation`,
which fails on the previous commit with the acknowledgement's error reported as
`ProtocolError`. With it the validation above runs 27 tests (16 unit).

## Reject the last confirmation waiter before resetting tags (#63, batch 4)

`Acknowledgements::reset` now rejects pending confirmations while the old delivery
sequence still identifies the last waiter, then resets the sequence. Otherwise
`wait_for_confirms` loses its error resolver and never sees the recovery cause.
The checkpoint is `Inner::reset`; all acknowledgement resets go through it.

Regression: `cargo test --locked --no-default-features --features tokio --lib reset_rejects_the_last_waiter`.
The unchanged fork fails the last waiter's result assertion (exit 101); the patch
passes (1 test, exit 0) on macOS arm64. The test also confirms tag 1 is reused
only after pending waiters end and its new acknowledgement succeeds. Upstream's
acknowledgement reset and futures-channel's sender-drop completion were inspected.

## Complete a promise once, including abandoned resolvers (#63, batch 4)

Only resolver handles count toward liveness; the last unresolved resolver
rejects with a BrokenPipe error and wakes the waiter. `Shared` keeps completion
separate from its takeable result, so neither a late resolver nor resolver drop
can replace an already consumed result. Explicitly rejected causes win over the
unknown abandoned-resolver fallback. All resolver creation, clones, completion
and drops use the same locked state. This follows futures-channel's independent
completion flag and sender-drop wakeup, inspected alongside upstream Promise.

The StartOk and SecureOk callers now complete their step promises at frame-write
completion, while their separate overall-handshake resolver remains pending.
Their shared template and generated code change together: otherwise the newly
observable lost resolver turns an ordinary handshake into a connection error.

Regressions:
- `cargo test --locked --no-default-features --features tokio --lib promise::tests`:
  the original fork fails the wakeup and permanent-completion assertions (exit
  101; 1 passed, 2 failed); the patch passes all 3 (exit 0).
- `cargo test --locked --no-default-features --features tokio --lib authentication_step_waiters`:
  the old generated caller fails its post-write completion assertion (exit 101);
  the patched caller passes for both StartOk and SecureOk (exit 0).
- `cargo test --locked --no-default-features --features tokio --test connection_retry`:
  all 3 tests pass (exit 0), including protocol-header retries and normal auth.

Validation is on macOS arm64. Ordering observes wakeup, frame-write completion
and the separate handshake result, without sleeps in the new tests.

## End partial basic.get deliveries with their channel (#63, batch 4)

`BasicGetDelivery::cancel` takes the partial message once, releases its receive
reservation and rejects its resolver with the channel's known cause. Every
channel close, connection error, recovery initialization and recovery reset
calls that checkpoint. Completed messages keep their result and reservation
until the recipient drops them. Upstream content assembly and consumer cleanup
were inspected; this uses their existing take-and-reject ownership pattern.

Regression: `cargo test --locked --no-default-features --features tokio --lib partial_get_tests`.
On the preceding fork the terminal-path test fails because closing leaves the
get pending (exit 101); completed delivery preservation already passes. With
the patch all 3 tests pass (exit 0) on macOS arm64. Tests cover clean and error
closing, closed, connection error, recovery and reset, repeated cancellation,
first-cause retention, and both partial and completed receive-budget ownership.
## Keep publisher-confirm fixtures on the existing Delivery interface (#63 lint)

The publisher_confirms example and its symlinked integration test now build
expected deliveries through `Delivery::mock`, setting their existing public
properties and acker fields. The private receive reservation stays owned by the
constructor. The socket-state wake-storm test initializes its readiness flags
with its state, removing field_reassign_with_default without weakening the lint.

Regression/check: `cargo clippy --locked --no-default-features --features tokio --all-targets -- -D warnings`.
Before this fixture-only patch it fails (exit 101) on both Delivery struct
literals and the socket-state initializer; afterwards it passes (exit 0), on
macOS arm64. The existing library wake-storm test also passes. No broker test
is claimed executed by this compile/lint check, and no lint was suppressed.

## Disable duplicate topology collection at Registry (protocol plan W1b)

The protocol plan's W1b cutover disables lapin automatic recovery and duplicate
topology collection. Boundless's journal owns restoration once W7d adds explicit
reconnect.
`ConnectionProperties::with_topology_collection(bool)` defaults to `true` for
existing callers. Setting it to `false` makes every Registry declaration,
binding growth path a no-op and topology extraction empty.
This includes bindings to externally managed exchanges and queues that were
never declared through the connection. The retired topology budget cannot turn
a successful broker result into a metadata retention refusal.

The flag is authoritative even with automatic recovery enabled: recovery then
restores no exchanges, queues or bindings. This combination is accepted.
QueueDeclareOk still returns the broker's queue name and counts, and ConsumeOk
still establishes live consumer routing. Consumers still recover when upstream automatic recovery is enabled. Boundless's pin and connection construction change in its later work;
this patch changes only the fork.

Registry regressions inspect private storage, cloned registries,
external bindings and declarations in both modes. Channel regressions dispatch
protocol replies through the expected-reply machinery, check caller results and
a routed delivery, and inspect recovery snapshots with collection disabled in
both collection/automatic-recovery builder orders. These tests require no running RabbitMQ instance.

Regression: `cargo test --locked --no-default-features --features tokio --lib -- registry::tests channel::`.
All 8 tests pass (exit 0) on macOS arm64, including the existing channel
authentication and partial-get regressions. The new tests establish empty
storage, preserved broker results and routing,
empty exchange/queue recovery snapshots, and unchanged default collection.
`cargo clippy --locked --no-default-features --features tokio --lib -- -D warnings`
and `cargo fmt --all -- --check` also pass (both exit 0).

## Refresh locked certificate verification dependencies (#312)

Update the fork lockfile's rustls-webpki 0.103.15 to 0.103.16 and
webpki-root-certs 1.0.9 to 1.0.10, the smallest patched releases for
RUSTSEC-2026-0382 and RUSTSEC-2026-0383. They reject distrusted emSign
intermediates and remove the affected bundled trust anchors. The manifest's
compatible dependency constraints and lapin behavior are unchanged.

Regression coverage: the Tokio-only lapin library suite and Boundless's
AMQP module, with the main lockfile resolving the same fixed TLS packages.

## Keep the advisory-fixed AMQP source in the pin closure (#312)

Pin amq-protocol 83c33d2497d84653a5ce1ad0402d8d702bf940db in Cargo.toml
and Cargo.lock. That fork refreshes its own webpki and root-certificate locks;
its protocol implementation is unchanged. The webpki 0.103.16 and roots
1.0.10 resolutions above remain fixed. Regression coverage: the complete
Tokio-enabled library suite and Boundless's complete AMQP library tests.

## Report the receive or queue bound that was exceeded (#201, W11e)

`ResourceLimitExceeded` previously discarded which check failed, so an embedding
application could report a single oversized body, a retained delivery count, an
event queue or an internal RPC queue as retained body bytes. It now carries a
`ResourceLimit`, the actual maximum and the attempted total when representable.
`Budget::reserve` checks one body's advertised bytes before aggregate bytes and
delivery count; queue owners supply their own count bounds. Reservation ownership,
queue sizes and non-recoverability are unchanged. Topology collection is outside
this patch. Since the #783 patch below, the I/O loop holds a header that has no
room instead of reserving it, so `RetainedBytes` and `RetainedMessages` are no
longer answered.

`IoLoop::parse` reports an oversized peer frame as `FrameTooLarge`, retaining
its whole advertised size and the receiving maximum. This keeps a malformed peer
response distinct from local resource exhaustion. Boundless maps these errors
only at `amqp::Native::lapin`.

**Close(501) for an oversized known frame (Boundless #2514).** Upstream answers
a frame above its limit with `report_protocol_violation(FRAMEERROR)`, which asks
for Connection.Close(501) as AMQP 0-9-1 §4.2.3 requires, and then loses that
write when `critical_error` stops I/O. An earlier version of this patch replaced
the request with `critical_error(FrameTooLarge)` and recorded no reason; the
typed error it needed does not exclude the request. The request is restored
through the #378 owner, and `FrameTooLarge` stays the connection's end:
- `IoLoop::parse` refuses the 7-byte prefix of a METHOD, HEADER, BODY or
  HEARTBEAT frame above the frame ceiling through
  `Channels::reject_oversized_frame`, the same guarded admission as a parsed
  rejection (`Channel::reject_frame_error`). `rejection_reply` gives its Close:
  501, "frame too large: N bytes", class 0, method 0.
- Silence instead, as today: a frame of an undefined type, and a frame already
  wholly buffered whose end octet is wrong (§4.2.3 requires both to close
  without sending anything); and every prefix before Connection.Open is wholly
  written on this transport (§2.2.4; the client is open once it has sent Open,
  §2.3.7). Serialization carries whether a frame is Open
  (`FrameSending::opens_connection`) to the write that completes it, and a
  transport reset clears the fact. Upstream checks its own early bound before
  OpenOk and requests the Close at any stage; this difference is §2.2.4's.
- The prefix stays unconsumed, so from the admission until the Close write
  settles the loop neither reads nor parses (`IoLoop::refusing`). Its error
  reaches `critical_error` from both parse entries, the nested one in the read
  loop included, and is handed off once. End of input read in the same pass
  does not retire the write, before OpenOk included.
- The claim is a bounded write attempt (#378's ten-second timer); a failed or
  abandoned write still ends with `FrameTooLarge`. The refused frame's unread
  payload precedes any CloseOk, so the close handshake stays incomplete, as it
  would upstream.
- The consumed-length check after parsing is deleted: the prefix check reads
  the same declared length, and the protocol header has a fixed size.
Reassess the inherited write loss when an upstream release writes its
requested Close. Regressions: `connection::oversize_close_tests` (each known
type, a held write with a processed readable wake and no read or parse, prefix
and end of input in one pass on both sides of Open, a failed write, a stop
while the RPC worker holds the refusal's command and while its write is held,
the bad-end precedence pair, the type-9 and bad-end controls,
and the Open boundary with Open held at its last byte), and
`connection::memory_limit_tests` (`an_oversized_frame_prefix_is_refused_without_growth`,
`a_lower_tune_offer_governs_before_open_ok` with Close(501), and
`an_incoming_frame_over_a_low_proposal_is_refused_before_tune` with silence).
Boundless `an_oversized_peer_frame_is_an_invalid_response_before_its_body_arrives`
relies on the Close and the typed end.

Regressions (macOS arm64): `cargo test --locked --no-default-features --features
tokio --lib limits::` checks the exact three body/delivery limits and release;
`cargo test --locked --no-default-features --features tokio --lib queue_reports`
fills both real queues and checks their exact count failures. Boundless's
`oversized_content_is_rejected_before_body_allocation` checks the body's own limit;
`an_oversized_peer_frame_is_an_invalid_response_before_its_body_arrives` sends only
an over-limit frame header and checks the program-visible peer failure.

## Acknowledge a peer's Connection.Close before retiring the transport (#369)

Shutdown drops pending frames and poisons the queue; recovery poisons channel
zero too. Both then submitted Connection.CloseOk through the poisoned queue,
so the peer read EOF. Reordering submission alone would still let shutdown drop
the queued acknowledgement. `Frames::Inner::push` is the private admission
checkpoint: only Connection.CloseOk on channel zero passes either poison;
ordinary work keeps the original rejection cause. Bulk content admission stays
poisoned. No poison is cleared and no retry or recovery policy changes.

The single SendConnectionCloseOk command waits for the existing frame-write
promise before calling the retirement hook with its original error. Its
before_connection_close_ok hook releases Connection.Blocked's write hold only
after shutdown/recovery has rejected ordinary queued work; otherwise an alarmed
peer's close deadlocks behind that hold. The generated method no longer retires
at queue admission; templates/lapin.json and regenerated src/generated/channel.rs
agree. This prevents non-200 closes from marking I/O errored before CloseOk is
written. The command is the retirement hook's sole caller.

HandshakeResolver is the private completion owner from ProtocolHeader through
OpenOk, including auth_starter_async, continue_auth_async and finish_auth_async.
ConnectionStatus holds only a weak handle, so it neither keeps an abandoned
handshake alive nor cycles through a completed Connection. On peer Close this
owner reserves the original cause before choosing shutdown or recovery and
before either rejects ordinary work. Queued reply cancellation,
AuthenticationGuard completion and cancellation all pass
through it; auth errors cannot send a competing retirement command while CloseOk
is pending. The same SendConnectionCloseOk command releases the owner after the
write attempt ends. No queued-reply retention path remains. Ordinary RPCs still
reject at shutdown, and the ordinary Promise completion latch is unchanged.
ConnectionStatus::blocked's comment documents the closing handshake's release
of the hold.

RabbitMQ Java client's AMQConnection.handleConnectionClose and
AMQChannel.quiescingTransmit were inspected: shutdown rejects application work
while its acknowledgement still transmits before final shutdown.

Regressions on macOS arm64:
- `cargo test --no-default-features --features tokio --locked --test connection_close`:
  f34c12f reads EOF in all three initial owned-peer cases (exit 101).
  The patch covers completed handshake with heartbeat zero, code 200 with
  recovery off; code 320 rejecting a pending declaration with its original
  cause; and code 320 through recovery initialization with zero retry attempts.
- The same target adds a blocked peer and a gated CloseOk write during Open.
  The gated test fails on the admission/retirement-only repair (exit 101, EOF)
  when its failed-handshake caller stops the driver; with deferred rejection
  it decodes CloseOk before returning the original 530 cause. The ordinary
  cases also check that CloseOk is the last and only close response.
- The asynchronous-auth regressions hold each of the starter, continuation and
  finish arms, then hold the actual CloseOk write. Releasing authentication
  (both success and error) leaves the outer handshake pending. Releasing the
  write lets the peer decode CloseOk and completes once with the original 530
  peer cause. On the reviewed 1e71e38 baseline all three auth-arm tests read
  EOF (exit 101). A shared-owner unit test checks reservation, late auth errors,
  dropping an auth resolver and permanent completion directly.
- `frames::close_ok_tests` checks the private admission checkpoint for both
  poisons, original Arc cause rejection, and admission versus write completion.

Validation (all exit 0): `cargo test --lib --features tokio --locked` (32 tests);
Tokio-only `connection_close`, `connection_retry` and `supplied_driver` (8, 3 and
8 tests); Tokio-only library build and strict Clippy (`--lib --tests -- -D
warnings`); and rustfmt checks of every touched Rust file. `cargo fmt --check`
also passed before the final handshake/blocked cases; those added files are
included in the final per-file check. Broker-dependent tests, including
tests/connection.rs, are not claimed run.
This repair changes no Boundless API contract or observer mechanism.

## Settle a rejected frame's local close before retiring I/O (#378)

Boundless AMQP 0-9-1 connect relies on the original protocol error even
before Open. Upstream 4.13.0 and 4.13.1 request Close on malformed
heartbeats and channel-zero headers, but I/O may stop before writing it.
Making that write reliable here exposed a reply forbidden by §2.2.4.
Select the same error but skip Close dispatch and the write wait until
Open is fully written. Keep immediate handshake teardown before that point
and the bounded attempt afterwards. See
`parsed_rejections_answer_only_after_open_is_written` for both sides.
When upstream makes rejection writes reliable, recheck that it stays
silent until Open is fully written. Retire this guard only then.

Base: `966311590693c4b44bb0db0b9d7b105c650f3020`, without W5d observers.
A rejected peer frame could lose its requested local Close or have its original
`ProtocolViolation` replaced by the I/O owner's `ConnectionAborted`. The receive
path queued CloseConnection (or a channel-close future) and SetConnectionError;
critical_error stopped I/O before those commands and their write ran. Poison
then rejected the Close, or Drop canceled its RPC scope first. This predates
#369; its CloseOk-only poisoned admission stays unchanged.

Instances searched: all nine connection-method channel-zero checks (Start,
Secure, Tune, OpenOk, Close, CloseOk, Blocked, Unblocked and UpdateSecretOk);
invalid heartbeat and channel-zero content header; unexpected replies, content
headers, content classes and bodies through report_protocol_violation; and
invalid single Ack/Nack through acknowledgement_error. All three native verdict
construction paths now use Channel::reject_frame. The multiple Ack/Nack
complete_pending_before loop cannot return its error while it owns the pending
map; an empty set succeeds, so that is not a reproduced rejection instance.
Automatic connection/channel cleanup, caller-requested closes, parse/size
errors and invalid connection states do not return ProtocolViolation after
requesting a local close. The missed fatal-error publication path for those
errors is covered by the W1-D2 Q5 follow-up below.

The checkpoint is shared ConnectionStatus shutdown ownership. Channels::handle_frame
holds its private serialization guard before entering any channel receive lock;
Channel::reject_frame reserves the original verdict there, before queueing the
write handoff. All Channels connection close, error, shutdown poison and recovery
transitions use the same guard. Driver stop and IoLoop::drop enter through
Channels::set_connection_error, so neither can publish ConnectionAborted first.
The private RPC actor no longer owns a separate rejection flag. An already queued
SetConnectionClosed, local close, peer Close, error or explicit stop can abandon
the attempt only with the original verdict. Explicit stop abandons immediately.
Historical, superseded consumer checkpoint: public RPC-queue callers passed
through InternalRPCHandle::await_reply to resolve lost resolvers and retired
replies. On the current reviewed combined revision 71564e829bb74666d49e7bf4d7391f9ff9606c07,
Promise State::complete owns that decision before any receiver, sink or map
consumes it; await_reply is test-only. Historical commands/results in this #378
section are retained as evidence of the earlier implementation, not the current
checkpoint. Already-completed replies keep their value.
Closing admission changes channel state without canceling a partial basic.get.
Normal input is discarded while rejecting; a later Close cannot run native
teardown against the retained verdict. Reads remain active to observe EOF,
except while an oversized prefix is refused (W11e), when nothing is read.
Handshake rejection reuses #369's HandshakeResolver, released only when the write
settles or is abandoned. A local Channel.Close remains channel-scoped; its
original verdict still ends the connection. Blocked writes are released for the
required Close. Frames::Inner::push and CloseOk-only poison admission are unchanged.

The write attempt races a ten-second runtime timer. Lapin has no close or
handshake deadline setting to reuse (ConnectionProperties, configuration, TCP
entry points and handshake/RPC paths were searched). Its negotiated heartbeat
may be zero and is canceled during closing, so it cannot bound this attempt.
The private constant gives an already rejected connection a finite best-effort
write without adding a public knob. It is a local policy choice, not a duration
copied from another client. Successful poll_write means transport acceptance,
not proof of peer delivery. Timeout, transport failure, peer EOF and competing
shutdown retain the original ProtocolViolation; none substitutes a timeout or
ConnectionAborted end. A rejected connection also skips potentially pending
transport poll_close during physical retirement, and exits the outer handshake
retry loop even when a caller configured connection backoff. An admitted end
cannot become a second connection attempt.

Source precedent: rabbitmq/amqp091-go `connection.go` at
`30d99a718190e4dbd6c77d030b22b6b4fbf33b94`, closeWith defers shutdown until its
close exchange returns; dispatch0 sends CloseOk before shutting down its writer.

Regression evidence: macOS arm64, Rust 1.98.1, this patch on the base above.
Commands below ran through the machine's build-slot wrapper, with incremental
compilation disabled and the checkout's own target directory.

- Before the fix: `build-slot cargo test --no-default-features --features tokio
  --locked --test connection_close
  rejected_connection_close_is_written_before_the_protocol_violation_retires_io
  -- --exact`: **101**, actual wire read failed with UnexpectedEof, `early eof`.
  The original verdict happened to win that run; the write was still lost.
- Baseline `build-slot cargo clippy --no-default-features --features tokio --lib
  --tests --locked -- -D warnings`: **0**.
- Fixed `build-slot cargo test --no-default-features --features tokio,smol
  --locked --test connection_close`: **0**, all 11 tests, including unchanged
  #369 CloseOk/blocked/auth/recovery regressions, the actual Close 503, partial
  basic.get, blocked/unblocked rejection, handshake write failure, other content
  and reply rejections, and single Ack/Nack Close 406.
- Two further runs of `build-slot cargo test --no-default-features --features
  tokio,smol --locked --test connection_close
  rejected_connection_close_is_written_before_the_protocol_violation_retires_io
  -- --exact`: **0**, **0**. Together with the module run, three final regression
  runs; each exercises all four pending-Declare/partial-Get × blocked/unblocked
  schedules and proves a held write cannot finish the original waiter early.
- `build-slot cargo test --no-default-features --features tokio,smol --locked
  --no-fail-fast`: **0**, 61 unit/integration tests and 7 doctests. All broker
  tests ran against an isolated RabbitMQ 4.3.5 with owned ports, data and process
  PIDs; no tests were skipped or ignored. This includes
  frames::close_ok_tests and the shared handshake-owner regression.
- `build-slot cargo build --no-default-features --features tokio,smol --locked`:
  **0**.
- `build-slot cargo clippy --no-default-features --features tokio,smol
  --all-targets --locked -- -D warnings`: **0**, no new or baseline findings.
- `build-slot cargo fmt --all --check`: **0**.

The private checkpoint unit regression
internal_rpc::tests::frame_rejection_keeps_its_verdict_until_the_close_write_settles
covers successful and failed writes, queued ConnectionAborted, SetConnectionClosing,
InitConnectionShutdown and a SetConnectionClosed queued before the write handoff.
Each arm retains the original verdict and publishes one end.
An initial added fixture incorrectly expected multiple Ack/Nack of an empty set
to reject and timed out (portable module command **101**); correcting that
fixture to exercise actual rejection paths passed the narrow rerun (**0**) and
the full suite above. No product assertion was weakened.

### #378 missed fatal-error publication path (W1-D2 Q5), 2026-10-30

Base: `202997c40025cc56fc5cf8c639c6a158705a8e3a`. Class: a fatal connection
error is replaced by `ConnectionAborted`. Non-rejection fatal receive errors
(`ResourceLimitExceeded` and `FrameTooLarge`) still queued SetConnectionError
through InternalRPC after stopping I/O. If the actor had not run before
IoLoop::drop, the fork's synchronous fallback published Aborted and canceled the
same RPC scope. First-error retention then made the wrong cause observable to a
pending Get, the native error event and Boundless's canonical physical end.
The oversized-content and oversized-frame Boundless effects reproduced this at
the unchanged pin; no successful baseline sample is claimed as a reproduction.

IoLoop::critical_error now always enters Channels::set_connection_error
synchronously in its non-recovery fatal branch. The existing shared
ConnectionStatus shutdown guard remains the checkpoint. The private single
fatal disposition cannot queue this publication after I/O disposal anymore.
There is no new owner, state, callback, carrier or recovery. The deferred first
ProtocolViolation/local Close-write attempt and the recoverable-error branch
are unchanged; drop and explicit stop keep their existing fallback.

Upstream v4.11.0 (`0dc84fc1`) queues the fatal error through InternalRPC on this
path. Upstream has no fork IoLoop::drop fan-out that can publish a competing
Aborted and cancel that task. Our supplied/scoped-driver drop fallback is
required to settle native waiters on abandonment, so this fork must publish the
actual fatal cause through its existing synchronous shutdown checkpoint before
retiring I/O, rather than copy upstream's asynchronous route on this branch.

The existing internal_rpc::tests::frame_rejection_keeps_its_verdict_until_the_close_write_settles
checkpoint test retains its six rejection/write/competing-shutdown schedules.
Two additional cases publish ResourceLimitExceeded and FrameTooLarge through
Channels::set_connection_error before polling the real RPC actor's competing
Aborted command. The native event and frame poison must keep the typed original
verdict and publish one end. No private API is widened or test hook added.
Boundless's two real-peer effects cover the critical_error route and separately
assert the original Get result, canonical physical terminal and close share
that failure identity.

Validation (macOS arm64, on the base above with this patch): all commands use
build-slot, CARGO_INCREMENTAL unset and this checkout's own target.

- `cargo test --no-default-features --features tokio,smol --lib --locked --
  internal_rpc::tests::`: **0**, all 14 tests, including the extended checkpoint.
- `cargo test --no-default-features --features tokio,smol --locked --test
  connection_close --test supplied_driver`: **0**, all 16 + 11 tests, including
  held/rejected Close writes, EOF, competing shutdown and supplied-driver stop.
- `cargo clippy --no-default-features --features tokio,smol --lib --tests
  --locked -- -D warnings`: **0**.
- `cargo fmt --all --check`: **0**.

An initial test-only relocation to io_loop::tests failed compilation (**101**)
because InternalRPC::run is private. It is not a defect reproduction. That
relocation was discarded; neither private API is widened in this patch.
The prior Boundless oversized-content/frame wrong-result runs are the observed
regression evidence; the real-peer reruns against this pin are recorded by the
Boundless package.

### #378 review corrections (F1–F3), 2026-10-27

Source precedents read before the correction:
- amqp091-go connection.go at `30d99a718190e4dbd6c77d030b22b6b4fbf33b94`,
  CloseDeadline/setDeadline apply a caller-supplied socket deadline before the
  close exchange; closeWith defers shutdown until that exchange returns. Its
  30-second default is a connection/handshake timeout, not a close-write bound.
- rabbitmq-c amqp_api.c/amqp_socket.c/amqp_connection.c at
  `8b7471eab8d09536b3c104dbb30a65699cf48104`: connection_close uses simple_rpc,
  whose optional rpc_timeout bounds wait_frame_inner, but simple_rpc_inner calls
  amqp_send_method with an infinite write deadline. This is not a bounded close
  write precedent: the lower amqp_send_method_inner/send_frame_inner APIs accept
  explicit deadlines, but connection_close does not supply one to the write.
  A null RPC timeout is infinite; its separate default login timeout is 12 seconds.
  Go's socket deadline is the applicable bounded-write precedent; neither client
  supplies a reusable lapin setting or a close-write constant to copy.

Regression evidence: Darwin arm64, Rust 1.98.1, this correction on
`f30dd76a77e09d483e5555f7c21a3d6510b8be0a`. Every cargo invocation below
used build-slot, CARGO_INCREMENTAL=0 and the checkout's own target.

- With the previous production sources restored (new fixture and Tokio test-util
  only), `cargo test --no-default-features --features tokio,smol --locked
  --test connection_close rejected_close_ -- --nocapture`: **101**, all five
  new regressions failed. Pending write, peer EOF and later peer Close hit the
  fixture's bounded completion assertion. Explicit stop produced IOError /
  ConnectionAborted instead of ProtocolViolation 503. Local close returned the
  wrong end kind/code. No fixture schedule or assertion was changed for this run.
- Fixed `cargo test --no-default-features --features tokio,smol --locked
  --test connection_close`: **0** three consecutive final runs, 16 tests each.
  The five new tests cover permanently pending writes (paused clock advanced
  explicitly), peer EOF, local close with partial Get, peer Close and explicit
  stop while the write is held. They use controlled gates, not sleeps. Existing
  wire tests retain Close codes and end kind/code, with only necessary write /
  waiter ordering. Exact text, full diagnostics and empty-tail assertions removed.
- `cargo test --no-default-features --features tokio,smol --locked --lib
  frame_rejection_keeps`: **0**, expanded shared-checkpoint regression.
- `cargo test --no-default-features --features tokio,smol --locked
  --no-fail-fast`: **0**, 66 unit/integration tests and 7 doctests, none ignored;
  isolated RabbitMQ 4.3.5 with owned ports/data/PIDs. The first full run was
  **101** because the old classification fixture sent a peer Close after a
  rejection on the same connection. The independent peer-Close arm now uses a
  fresh connection; its classification assertions are unchanged.
- `cargo build --no-default-features --features tokio,smol --locked`: **0**.
- `cargo clippy --no-default-features --features tokio,smol --all-targets
  --locked -- -D warnings`: **0**, no baseline or new warnings.
- `cargo fmt --all --check`: **0**.

### #378 narrow re-review: cancelled public RPC callers (F2), 2026-10-27

Class: a public caller awaiting a queued/scoped RPC reply returns resolver-loss
BrokenPipe, or remains pending on an unprocessed command, after a protocol
rejection has already reserved the connection's end. Merely guarding the actor's
CloseConnection handler cannot govern a command that is never processed.

Source inventory and instances:
- Connection::close -> close_connection_checked: SetConnectionClosing can retire
  the scope before the CloseConnection resolver is constructed/enqueued.
- Connection::create_channel and Connection::update_secret: their single queued
  command owns the caller's resolver; queue or spawned-task retirement can lose it.
- Acker::ack/nack/reject: all use the one private Acker::rpc funnel, with the same
  resolver ownership after its initial error check and before the reply returns.
- Channel::close and Channel::basic_cancel do not enqueue multiple actor commands:
  their frame and expected-reply registration use one Frames lock. Retirement
  rejects registered replies; later pushes see the original poison. Other
  generated method replies use that same frame path. Publisher confirmations
  are retained in the acknowledgement map and rejected by channel error cleanup.
  They are not instances of this RPC-command cancellation class. Fire-and-forget
  cleanup has no public caller promise; handshake completion keeps #369's owner.

Historical checkpoint and enforcement (superseded by the current completion
owner described in the reconciliation section): all public RPC-queue waits used
the private InternalRPCHandle::await_reply entry, including Acker's RPC funnel.
The handle carried the same ConnectionStatus as Channels, not a new end
owner. Resolver-loss BrokenPipe and a pending reply after full scope retirement
are projected to that owner's reserved ProtocolViolation. With no reservation,
ordinary cancellation retains BrokenPipe. Completed successes and other completed
errors are preserved. The existing stopped Event also wakes retirement listeners
when its last task guard drains; listening before checking the state prevents a
missed stop, including a caller arriving after retirement. Waiting for the drain
keeps TaskScope's existing final-poll rule: already-ready replies propagate before
external cancellation. No new timeout, result registry or close path is added.

Source precedent: amqp091-go connection.go at
`30d99a718190e4dbd6c77d030b22b6b4fbf33b94`, Connection.call reads the buffered
shutdown reason when the RPC channel closes, rather than replacing that reason
with generic channel closure. Lapin's existing TaskScope::wrap likewise polls a
ready reply once before dropping stopped work.

Regression evidence: Darwin arm64, Rust 1.98.1, this patch on
`87741d17e90e8ba05cc8ce3ad8e79c8a5162cfb4`. All cargo commands use build-slot,
CARGO_INCREMENTAL=0 and this checkout's target.

- Before the production fix, `cargo test --no-default-features --features
  tokio,smol --locked --lib local_close_between_commands_keeps -- --nocapture`:
  **101**, returned IOError/BrokenPipe (lost last resolver), not ProtocolViolation
  503. A test-only Notify gate pauses immediately after SetConnectionClosing;
  the controller witnesses the reserved verdict, fully retires the RPC scope,
  and only then resumes the caller before CloseConnection enqueue.
- Before the fix, `cargo test --no-default-features --features tokio,smol
  --locked --lib queued_rpc_callers_keep -- --nocapture`: **101** with the
  deterministic readiness assertion: retirement left the queued caller pending.
  An initial version awaited that pending reply; its owned process tree was
  recorded and terminated (**143**). The bounded reproduction uses a single
  state probe, not a sleep or timeout, and keeps the required end assertions.
- Fixed `cargo test --no-default-features --features tokio,smol --locked --lib
  internal_rpc::tests::`: **0** three final runs, five tests each. This includes
  the inter-command gate, six queued public-call routes, and a control that a
  ready scoped reply completes successfully before cancellation. The existing
  rejection/write and queue-limit checkpoint tests also pass.
- `cargo test --no-default-features --features tokio,smol --locked
  --no-fail-fast`: **0**, 69 unit/integration tests and 7 doctests, none ignored,
  using isolated owned RabbitMQ 4.3.5. #369's poisoned admission and CloseOk
  regressions remain unchanged.
- `cargo build --no-default-features --features tokio,smol --locked`: **0**.
- `cargo clippy --no-default-features --features tokio,smol --locked --all-targets
  -- -D warnings`: **0**.
- `cargo fmt --all --check`: **0**.

### #378 reply precedence and abandonment provenance (narrow review r2), 2026-10-27

Class: a completed RPC result is replaced by a reserved shutdown verdict, either
when its producer completes between the promise and retirement polls, or when a
real completed BrokenPipe is mistaken for resolver abandonment. The six callers
and frame-path exclusions inventoried above are unchanged.

Historical checkpoint, superseded on the current combined revision: the async
InternalRPCHandle::await_reply consumer rechecked the promise after full scope
retirement. The then-private stored shapes were Completion::Completed(Result<T>)
and Completion::Abandoned(Error), with only last-resolver Drop constructing
Abandoned. That consumer substituted the reserved rejection for abandonment or
an unresolved retired reply; completed genuine BrokenPipe stayed an I/O error.
The commands and results in this subsection are historical evidence for that
implementation. The current checkpoint is Promise State::complete, documented
in the reconciliation section: the private completion owner decides once for
all receivers, sinks and map forwarding. await_reply now makes no verdict and
exists only for tests. Public Error/ErrorKind and ordinary abandonment behavior
remain unchanged.

Source precedent: futures-channel 0.3.31 src/oneshot.rs represents sender loss as
Canceled separately from a sent value; a Receiver<Result<T, E>> thus distinguishes
abandonment from a producer's completed error. The change retains lapin's existing
arm-before-recheck listener loop and releases the state lock before notification.

Regression evidence: Darwin arm64, Rust 1.98.1, this patch on
7c0337164983e2320ffb417c248b2833a5272247. Every Cargo command uses build-slot,
CARGO_INCREMENTAL=0 and this worktree's target.

- Baseline `cargo test --no-default-features --features tokio,smol --locked --lib
  internal_rpc::tests::rpc_ -- --nocapture`: **101**, the success and ordinary
  error completed between polls and the completed genuine BrokenPipe all fail;
  each is replaced by ProtocolViolation. The abandoned-resolver arm passes on
  the baseline as a positive control. A test-only synchronous hook executes the
  ready producer and releases its final guard after the first pending promise
  poll and before retirement is observed, with no sleep.
- Fixed `cargo test --no-default-features --features tokio,smol --locked --lib
  internal_rpc::tests::`: **0**, three final runs, nine tests each; all four new
  cases and the existing inter-command, queued-caller and ready-reply controls.
- `cargo test --no-default-features --features tokio,smol --locked --lib
  promise::tests::`: **0**, three existing promise completion/abandonment tests.
- `cargo build --no-default-features --features tokio,smol --locked`: **0**.
- `cargo fmt --all --check`: **0**.
- `cargo clippy --no-default-features --features tokio,smol --locked --all-targets
  -- -D warnings`: **0**, no warnings.
- `cargo test --no-default-features --features tokio,smol --locked
  --no-fail-fast`: **0**, 73 unit/integration tests and seven doctests, zero
  ignored, with isolated owned RabbitMQ 4.3.5. #369's regressions are unchanged.
## Preserve native completion ownership (plan W4d)

Rule 7 requires the owner of an untaken native answer to retain its disposition.
At the preceding fork revision `f34c12f`, `src/promise.rs:24-30` only logged receiver
drop; `Shared::set` stored an answer in private receiver state. Dropping an outer
RPC/get future could therefore discard a completed result or its later answer.

The native receiver is now public as `Completion<T>`. Its Future and `with_sink`
transfer the actual typed result. Receiver drop closes and takes under the same
private state mutex used by `State::complete`;
that checkpoint owns explicit success/error and last-resolver-drop completion.
Only the receiver or its sink can take an answer. The sink runs once, outside
the completion mutex; it must hand work to the embedding owner's queue without
blocking or reentering lapin. A consumed answer cannot be completed again.
Tokio 1.53.3's oneshot `Receiver::drop` (close then consume), `Sender::send`
(return an untaken value) and futures-channel 0.3.31's sender-drop completion
were inspected in their source before implementing this handoff.

Channel RPCs expose synchronous `*_completion` admission methods generated from
the same template as their unchanged lazy async entry points, including
`basic_get_completion` and `basic_publish_completion`. The publish write's
completion hands over its `PublisherConfirm`; `PublisherConfirm::into_completion`
then transfers the broker-confirm receiver. The legacy explicit
`wait_for_confirms` drain retains its upstream returned-message API. Connection RPCs,
supplied connector handshakes and Acker RPCs expose the same typed native
receiver through their `*_completion` entry points. Pre-admission errors are
returned directly; the sink owns only an admitted operation's untaken result.
Internal RPC forwards its native receiver directly to the caller's resolver,
without an intermediate task poll that could lose a committed reply at stop.
This covers channel creation, connection close, secret update and Acker replies;
maintenance tasks keep their existing owner and scheduling.

Regression evidence (macOS arm64):

- `promise::tests` forces send-before-drop, drop-before-send, take-before-drop,
  concurrent send/drop, explicit error and last-resolver loss. It verifies one
  handoff and that the sink runs outside the completion mutex.
- `channel::completion_tests` drives actual expected-reply dispatch, complete
  get bodies and receive-budget release, empty/error get results, Ack/Nack with
  returned bodies, and publish-write completion handing off its confirm.
- `abandoned_native_handshake_completes_to_its_owner_on_stop` drives a supplied
  transport, abandons the native handshake receiver, stops and joins the physical
  owner, and observes its one error completion with transport destruction.

The crate's Tokio suite runs against an owned isolated RabbitMQ 4.3.5, including
the upstream broker tests, retry and supplied-driver tests and doctests.
Clippy checks all targets with `-D warnings`; formatting checks the crate and
the separately generated channel source. No Boundless adapter or pin changes
belong to this phase-0 patch; W14c consumes the confirm handoff.
The complete suite passes 40 unit tests, 17 integration tests and 7 doctests
(exit 0); Clippy, both formatting checks and code generation pass (exit 0).

## Retire the unused delivery tag snapshot

Boundless never requested a snapshot. Remove the API and its dispatch and
creation mutex from a5ac522. As in upstream v4.11.0 at 0dc84fc1, creation
uses the channel map write lock and frames go directly to dispatch. The
shutdown guard still protects rejection, selected errors and peer Close
publication. Stop and join still belong to the supplied driver. This adds
no retry, settlement or recovery, and leaves cancellation with that owner.

The Tokio ingress tests exercise the retained dispatch paths. In particular,
`reusing_a_channel_number_keeps_each_consumers_queued_delivery` holds a
delivery across removal and reuse of the sole channel number, then reads
both consumers' original bodies and tags. The other cases cover incomplete
and completed Get and consumer results on error and delivery after removal.
The supplied-driver immediate-stop test checks one handshake failure and
transport release after join.

## Retire automatic QoS snapshots and replay (owner audit, Rule 23/W7d)

Remove the local extension from `04c282a`: at `0b6c75f4`,
`src/channel_status.rs:59-70` retained confirmed QoS, `src/channel.rs:536-601`
replayed it during recovery, and `src/consumer.rs:137` retained per-consumer
prefetch. Boundless disables native automatic recovery and Registry collection
under W1b; its W7d journal owns restoration. Ordinary `basic.qos`, including its
native completion receiver, remains unchanged. The QoS reply now completes at
the ordinary generated reply dispatcher without a snapshot hook. Consumer
creation and all recovery paths have no local QoS snapshot to read.

Source comparison: upstream v4.11.0 `src/channel.rs:377-463` restores consumers
without these snapshots or QoS replay. The shared generator metadata and generated
reply variant return to that behavior while retaining W4d completion ownership.

Regression: `qos_replies_complete_without_adding_recovery_work` dispatches and
acknowledges both global and non-global QoS, then checks that an otherwise empty
recovery has no further QoS work. On `0b6c75f4` it fails (exit 101); after removal
it passes (exit 0). Validation uses `build-slot`, `CARGO_INCREMENTAL=0`, on macOS
arm64: Tokio fork suite, strict all-target Clippy, generator build and both normal
and generated-source format checks (all exit 0).

## Retire local two-stage topology restoration and queue remapping (Rule 23)

Remove the restoration extension in `8dc9c39`, not its later correctness fixes.
That commit's `src/channel.rs:389-513` and `src/channels.rs:274-289` added
connection-wide prepare/finish passes; `src/registry.rs` retained
`server_generated` provenance and remapped queue names, `src/consumer.rs`
made queue names mutable, and `src/events.rs` added `QueueRecovered`.
Boundless's W1b cutover disables native recovery and topology retention; Rule 23
assigns symbolic names and restoration to its W7d journal instead.

Ordinary opt-in native recovery returns to upstream v4.11.0's single
`Channel::start_recovery` path: reopen, confirm mode, exchanges and bindings,
queues and bindings, then consumers using retained names. No fork remapping
pass or event remains. QueueDeclareOk still returns actual broker facts and
ConsumeOk still installs live consumer routing. Registry collection mode remains
private and every insertion still checks it. Promise completion, partial-get
cancellation, confirmation reset, receive reservations, explicit close ownership
and the W4d/W7d hooks are preserved.

Regression: `native_recovery_uses_retained_queue_names_and_literal_bindings`
checks QueueDeclareOk facts, the retained queue name used by recovery and literal
binding keys. Against `8420aab` it fails (exit 101: empty requested name instead
of the retained name). After removal it passes (exit 0); only its recovery-call
adapter changes from the deleted prepare/finish pair to `start_recovery`.
The existing disabled-Registry storage and QueueDeclareOk/ConsumeOk delivery
regressions are adapted to the removed metadata/remap signatures. macOS arm64
validation through `build-slot`: Tokio suite, strict all-target Clippy, codegen
and both format checks pass (exit 0).

Boundless still has an inert `Event::QueueRecovered` match arm. Its landing owner
must remove that arm with the new pin; this fork commit does not edit Boundless.

## Split unused topology budget and recovery switches from 9556710 (Rule 23)

At `3d3d385`, `src/connection_properties.rs:72-78,144-152` exposed
`with_topology_limit` and `with_recovery`; `src/configuration.rs:108-141`
constructed a second Budget and three recovery flags, and `src/registry.rs:27-59`
counted retained metadata after successful protocol replies. W1b disables native
recovery and Registry collection in Boundless. These unused local controls do not
own the W7d journal's admission or restoration and are removed, together with
metadata estimators, resizing, fallible Registry returns and budget-associated
binding deduplication. Registry's collection gate and private storage remain.

Kept from the mixed patch: Rules 10/11/19 delivery/frame reservations and their
release ownership, bounded event/RPC queues, erasure, generation admission and
explicit close ownership. All later promise, partial-get and close corrections,
and W4d completion remain. Native recovery configuration and
`Channel::start_recovery` now match upstream v4.11.0, apart from preserved
correctness patches and Registry's optional collection gate.

Regression evidence on macOS arm64, through `build-slot`:
- `successful_topology_replies_are_independent_of_delivery_capacity` exercises
  QueueDeclareOk, exchange declaration and both binding reply paths with zero
  receive capacity. On `3d3d385`, the baseline fixture additionally selects the
  soon-removed zero topology limit and fails (exit 101: metadata reported as a
  MessageBytes refusal after broker success). After removal that obsolete fixture
  builder is deleted; all four replies complete and their topology remains
  available (exit 0). The test maintains ordinary result/capacity independence,
  not a removed API shape.
- `upstream_recovery_is_opt_in_and_preserves_explicit_backoff` verifies default
  recovery off/zero retries, opt-in recovery with 16 retries and explicit backoff
  preserved in either builder order (exit 0).
- `upstream_recovery_restores_the_existing_consumer_and_tag` drives native
  recovery through OpenOk and ConsumeOk, then receives on the original consumer
  with the retained queue/tag and replacement generation (exit 0).
- Complete Tokio fork suite (76 tests), strict all-target Clippy and normal plus
  generated-source format checks pass (exit 0). The retained QueueDeclareOk/
  ConsumeOk, reservation, queue-bound, completion and partial-get
  regressions are included. No new fork API is added.

## Retain complete peer Close facts on existing errors (plan W5d, Rule 18)

At `234fb729`, `src/channel.rs:1093-1115,1179-1190` converted native
Connection.Close and Channel.Close through `AMQPError::try_from`. In the pinned
amq-protocol `83c33d2`, `protocol/src/protocol.rs:23-27,62-77` retains only
recognized reply codes and text in `AMQPError`; both conversions discard
class/method identifiers.
Unrecognized or successful connection closes became InvalidConnectionState(Closed),
and channel closes used normal cancellation without retaining any peer fields.
Upstream lapin v4.11.0 `src/channel.rs:946-969,1033-1044` uses the same
conversions. Its existing Error kind/accessor
and private shared notifier, and h2's accessors over its private error data, were
inspected before choosing this additive mechanism.

`Error::remote_close() -> Option<&RemoteClose>` exposes either
`RemoteClose::Connection(protocol::connection::Close)` or
`RemoteClose::Channel(protocol::channel::Close)`. The current generated receivers first perform pure channel/state validation,
then capture the complete method before conversion or receiver effects. They
retain the validation result until observation/context retention completes,
then dispatch that error or pass the immutable capture to the native handler. Private shared error metadata is attached at
`Error::with_remote_close`, which preserves an already captured Close across
clones, notifier attachment and shutdown boundaries. Connection/channel status
keeps that metadata for the existing state-error fallbacks, including normal
cancellation, connection-wide closing and late operations. Child statuses refer
to their parent's connection status, so the closing transition cannot bypass the
capture while asynchronous shutdown is pending. Serialized-frame completions and
the I/O error return retain it too. A replacement handshake clears connection
metadata; channel generation changes and recovery finalization retire its status
metadata while errors already returned keep their original immutable Close.

No ErrorKind payload, equality, display/source, AMQP soft/hard classification,
recovery decision or lifecycle changes. In particular, unrecognized/successful
channel Close still emits no new consumer error or Event::Error. The enum's
variant is the received scope, even when a reply code's soft/hard class differs.
All four peer fields are verbatim, including zero class/method identifiers.
Boundless W5d must read the accessor before matching ErrorKind, add class_id and
method_id to Amqp.RemoteError, and take scope from the received method. Peer text
belongs to that response rather than an inferred cause or classification.

Regression evidence on macOS arm64, through build-slot with CARGO_INCREMENTAL=0:

- On `234fb729`, the native dispatcher regression with only an accessor scaffold
  returning None fails the raw Close retention assertion (exit 101). The scaffold
  adds no capture or propagation; both native Close handlers are unchanged in
  that before run. With this patch it passes (exit 0).
- `connection::remote_close_tests` drives the actual frame dispatcher and internal
  RPC owner for success, unknown, known soft and known hard codes in both scopes.
  It checks pending RPCs, partial basic.get, confirms, consumer/event errors,
  connection admission and channel fallback errors, plus unchanged normal channel
  cancellation and an unaffected sibling channel. An abandoned native handshake
  completes to its W4d sink with the complete Close. A status checkpoint test
  checks that replacement generations cannot inherit retired peer facts while
  the original error keeps them.
- Complete Tokio suite against owned RabbitMQ 4.3.5: 60 unit tests, 19 integration
  tests and 7 doctests pass (86 total, exit 0). Strict all-target Clippy, code
  generation and both crate/generated-source format checks pass (all exit 0).
  The generated Close receivers match the updated template; regeneration is
  repeatable.

The fresh W5d review found three uncovered paths at `7a13dfd1`:
`src/generated/channel.rs:1329` performed an effectful channel-zero assertion before capture;
`src/channel.rs:1555` rejected canceled authentication with a bare ConnectionAborted;
`src/io_loop.rs:268` enriched a clone at shutdown while returning a bare fallback.
Current Close-specific generator metadata performs pure channel/state validation
first, then captures either native Close before any validation-error dispatch or
receiver effects, retaining the same ProtocolViolation or state error.
All three authentication phases share a status-aware guard: explicit failure and
cancellation attach the recorded Close before resolver rejection and return.
Connector failure, handshake EOF and exhausted-backoff errors attach it before
propagation and driver return. Their error kinds and retry/close decisions stay.

The class search also reproduced missing fields when a Close targets a nonexistent
channel and when queued settlements run after Close removes their channel.
`Channels::receive_method` now retains either native Close on routing failure;
`invalid_channel_error` reuses the existing frame poison or connection capture for
removed-channel errors (including RPC lookup, repeated removal and header/body
fallbacks). No tombstone or extra retention map is added. Connection terminal
boundaries retain a Close supplied by their error too, so late errors keep a
channel-scoped Close that ended the connection, without reclassifying its scope.

Checked construction and return paths in the amended source:
- `src/error.rs:123,132,304`: the accessor and idempotent attachment preserve the
  error kind; ordinary constructors still start without inferred Close data.
- `templates/channel.rs:212` and `src/generated/channel.rs:1329,1638`: capture
  before both Close validators; handler capture passed explicitly.
- `src/channel.rs:904,1004,1042,1557`: start/continue/finish authentication guard;
  finish and Drop preserve the rejection kind and captured native fields.
- `src/io_loop.rs:218,244,270`: connector return, EOF and backoff fallback;
  attach before cloning, rejecting or returning.
- `src/channels.rs:113,122,143,171,183` and `src/internal_rpc.rs:440`: missing
  native-channel routing, removal and RPC/header/body fallback errors now retain
  actual Close facts; `src/frames.rs:220` reads existing channel poison.
- `src/channels.rs:189,196,212,308,348` and `src/connection_status.rs:80,92`:
  connection closing, closed/error/recovery/shutdown fan-out and late state errors.
- `src/channel.rs:176,194,204,796,811,881,1161,1226` and
  `src/channel_status.rs:126,298,314,333`: explicit channel fallbacks,
  connection-process rejection, close completion, recovery cause and generation
  retirement preserve metadata. Existing state/context and notifier semantics stay.
- `src/io_loop.rs:361,380,518,562,579,610,625,697`: critical I/O errors,
  serialized completions, state fallback, EOF, serialization, dispatch, parsing
  and Drop flow through the enriched boundary before public failure returns.
- `src/connection.rs:53,92,115,281,565` and `src/thread.rs:36`: stop, stop handle,
  driver join, Connection.run, handshake start and thread join either use the
  enriched terminal boundary or forward its exact Result; no new join error.
- `src/internal_rpc.rs:408,420,436`, `src/task_scope.rs:85,93`,
  `src/promise.rs:158,178,189,193,233` and `src/frames.rs:114,181,192,198,325`:
  RPC forwarding, scope cancellation, last-resolver fallback and frame/reply
  completion preserve typed errors; authentication's detached resolver is guarded.
- `src/internal_rpc.rs:265,339,344,465,480,495` and
  `src/frames.rs:38,45,61`: rejected/abandoned queued commands and generation skips
  retain actual poison facts before dropping a resolver. The existing poison map
  is shared independently of frame buffers, without a second map or an ownership
  cycle. `PromiseResolver::retain_remote_close` records metadata only; last-resolver
  drop keeps its BrokenPipe kind, message and State::complete ownership.
- `src/basic_get_delivery.rs:13`, `src/acknowledgement.rs:57,176`,
  `src/consumers.rs:96,102`, `src/consumer.rs:268,279,288`,
  `src/returned_messages.rs:53` and `src/error_holder.rs:17`: get, confirms,
  consumers, abandoned results and retained errors pass the original Error along.
- `src/channel_status.rs:29`, `src/acker.rs:120`, `src/heartbeat.rs:129`,
  `src/secret_update.rs:51` and `src/promise.rs:127`: stale-generation/admission,
  poisoned-settlement success, heartbeat, refresh logging and repoll failures are
  distinct local paths; no Close is fabricated. Heartbeat terminal errors use
  the same enriched connection boundary. Pre-I/O configuration/URI and native
  frame-limit/parser failures remain their existing independent errors.

Review regressions on `7a13dfd1`: nonzero-channel Close and real supplied-stream
async-auth Close fail (exit 101), with both handshake and driver errors checked.
The routing/state and queued-settlement regressions also fail before (exit 101).
After repair all eight dispatcher tests and the supplied-stream regression pass
(exit 0); the latter checks ordinary shutdown, missing-channel routing in both
native scopes and EOF, and joins all owners before comparing fields. ProtocolViolation, InvalidChannel, channel state and
IOError(ConnectionAborted) assertions protect the original classifications.

A further class regression on intermediate `fabaadcb` reproduces last-resolver
loss after a complete basic.get, received Close and RPC exit (exit 101). The
same test now passes after joining and dropping the driver-side fixture, leaving
only the retained message's settlement handle. The resolver checkpoint test
checks two resolver clones, an abandoned receiver/sink, one completion and the
unchanged BrokenPipe kind. Final macOS arm64 validation through build-slot:
60 unit + 19 integration + 7 doctests (86), strict all-target Clippy, fmt and
repeatable template generation all pass (exit 0). Queue admission, capacity,
stop behavior, retry decisions and error classification are unchanged.

## W5d receive observer (work in progress)

The current reviewed combined source revision is
71564e829bb74666d49e7bf4d7391f9ff9606c07, based on landed #378
355458c7fd33f2bbd7e6de28b10b4898ad31284e, which preserves #369 prerequisite
966311590693c4b44bb0db0b9d7b105c650f3020. Its current completion-owner checkpoint
and combined regression evidence are in the reconciliation section below.

Historical pre-#378 rebased lineage (not the current tip): 201b4b1 (W4d),
0e8a81c (W7d), 252e6da, c686e1b, fadaddc (topology removal), 3542674
(Close facts), 1ba7ca3 (observer/context), 099a9b3, a597a4e and
f930bdcbfeefdf2941acef1440eb9222b9769138. No old-line merge or restoration
path is added. Integration removes the obsolete raw-resolver shutdown Drop arm
and restores the Promise import required by the retained completion entry.
The merged generator templates produce the channel receive code.

One ReceivedClose envelope is attached to the original Error before
`defer_handshake_close`, retained across shutdown/recovery selection, and carried
by the existing HandshakeResolver until actual CloseOk frame-write completion.
The sole successful-write retirement hook and #369 poison admission remain in
place. The shared-owner unit test now checks the same envelope Arc and borrowed
context address, beside its original cause-Arc and once-only completion checks.
The first combined generator build exited 101 for the missing Promise import;
its corrected rerun builds successfully. Combined results are recorded below.
RabbitMQ-dependent workspace tests are not run without a configured broker.


Received connection/channel Close is captured once before rejection, poison or
shutdown effects. The immutable ReceivedClose envelope carries the observer's
opaque context through status, errors and completion paths. Observer selection
is fixed by method scope; per-channel observers are installed before Channel.Open.
Configuration is immutable after installation. Callbacks run synchronously on the
I/O thread under the shutdown guard before teardown. They must not wait in
production or reenter native code.
These checkpoints use private envelope fields, first-write status setters and the
single generated receive entry, rather than changing close classification.

Historical pre-#369 macOS arm64 regression evidence on observer work based on 51805ee0:
`cargo test --test remote_close_observer -- --nocapture` exited 101: four
observer regressions passed; `idle_connection_close_notifies_before_shutdown`
and `connection_close_context_precedes_rejection_effects` failed reading required
Connection.CloseOk with UnexpectedEof. The existing shutdown/frame poison defect
was tracked as Boundless #369 and is now repaired by the landed prerequisite
966311590693c4b44bb0db0b9d7b105c650f3020. Neither test was weakened.
`cargo test --lib connection::remote_close_tests::first_received_close_envelope_is_retained_by_status_and_error`
exited 0 (one passed). `cargo build --features codegen-internal` and generated-file
formatting exited 0. All compile/test commands ran through build-slot.
This is WIP evidence; remaining native checks and Boundless integration follow.

Historical follow-up evidence on the same pre-rebase observer implementation: `cargo test --lib`
exited 0 (61 passed); `cargo test --features tokio --test supplied_driver`
exited 0 (11 passed). `cargo test --workspace` exited 101 after the 61 unit
and conn_refused tests passed: the existing connection integration requires
RabbitMQ and failed with Connection refused (os error 61). No broker was
configured for this run. `cargo test --test remote_close_observer` was repeated:
exit 101, four passed and the same two #369 CloseOk reads failed with
UnexpectedEof (early eof), at test helper frame-header read. The rejected-channel
subcase remains unreached after its accepted control fails. No tests are ignored.
Strict `cargo clippy --lib --tests --locked -- -D warnings` first exited 101
for the new accessor's missing must_use; after adding it, exit 0. Final
`cargo fmt --all --check` exited 0 after formatting the new fixtures. Commands
ran through build-slot on macOS arm64. Code was first committed as 52245298;
this follow-up changes only formatting, must_use and this evidence.

Historical pre-rebase verification disposition (macOS arm64, observer tip
8a82380866770af95512327432122f4e52642e24): the RabbitMQ workspace integration
run is NOT RUN without a configured broker, per the landing owner. The earlier
attempt and its connection-refused result above are historical evidence, not a
passed gate. The observer's two Connection.CloseOk tests remain unchanged and
blocked by #369; the four other observer tests, 61 library tests, 11 supplied
driver tests, seven doctests, strict Clippy and formatting retain their recorded
results. No shutdown/frame-poison repair is included.

Historical additional W5d rejection controls (macOS arm64, based on f0d2cde5): a test-only,
nonblocking close-dispatch probe sits immediately before close_connection in
reject_connection_frame. The private probe records class/method ids; no native
shutdown order or production observer API changes. The wrapper control checks
one unchanged ProtocolViolation/503 with its original text and ids 70/20.
The received nonzero Connection.Close control installs distinct connection and
child observers, checks accepted=false and no dispatch inside the callback,
then checks retained context and exactly one dispatch with ids 10/50. The child
observer is never selected. These controls need no broker or Connection.CloseOk.
`build-slot cargo test --lib --locked channel::topology_collection_tests::`
exited 0 (eight passed). New unnecessary qualifications were then removed;
`build-slot cargo clippy --lib --tests --locked -- -D warnings` exited 0, and
`build-slot cargo fmt --all` exited 0.
`build-slot cargo test --lib --test remote_close_observer --test supplied_driver --features tokio --locked --no-fail-fast`
exited 101: all 63 unit tests and 11 supplied-driver tests passed; four observer
tests passed and the same two Connection.CloseOk tests failed at the required
frame header read with UnexpectedEof (early eof), then JoinError::Panic. Their
assertions remain unchanged. The accepted control still prevents that existing
integration test reaching its nonzero rejected subcase; the new independent
native unit control covers rejection before effects. These failures predate the
landed #369 prerequisite and do not describe the combined rebased tip.
RabbitMQ workspace integration remains NOT RUN without a broker.


### Historical failing #369/observer WIP evidence (macOS arm64)

Commands use the machine's `build-slot` wrapper, local fork resolution and
`CARGO_INCREMENTAL=0`. These historical commands ran the pre-#378 rebased source
based on full tip f930bdcbfeefdf2941acef1440eb9222b9769138. The reviewed combined
revision is 71564e829bb74666d49e7bf4d7391f9ff9606c07; its current
checkpoint and passing combined evidence are below. Preserve these failing WIP
results as historical evidence, not a combined regression pass.

- `build-slot cargo build --no-default-features --features tokio,codegen-internal --locked`
  with `LAPIN_CODEGEN_DIR=src/generated` (absolute checkout directory at execution):
  exit 0 after the missing Promise import correction. The generator produced
  the committed channel source; no generated code was edited by hand.
- `build-slot cargo fmt --all`: exit 0.
- `build-slot cargo test --lib --test connection_close --test remote_close_observer --test supplied_driver --features tokio --locked --no-fail-fast`:
  exit 101, 86 passed and four failed (zero ignored). Library: 63 passed/two
  failed; connection_close: eight passed; observer: five passed/one failed;
  supplied_driver: ten passed/one failed. The shared HandshakeResolver envelope
  pointer/cause pointer control and
  `frames::close_ok_tests::poisoned_admission_keeps_only_the_connection_close_acknowledgement`
  both ran and passed. All eight #369 actual-wire/held-auth regressions passed.
- The transportless unit fixtures
  `remote_connection_close_reaches_channels_and_pending_completions` and
  `remote_close_completes_an_abandoned_handshake_with_its_peer_facts` failed with
  `Elapsed(())` after ten seconds. They have no writer completing the now-admitted
  CloseOk; the former still explicitly asserts the old poison-rejects-CloseOk
  behavior. Their assertions await the reviewed fixture cutover.
- `connection_close_context_precedes_rejection_effects`: accepted route decoded
  actual CloseOk; rejected=true failed its local Connection.Close503 read with
  `UnexpectedEof (early eof)`, then JoinError::Panic. Its assertions and the
  production rejection path are unchanged, pending the design answer.
- `close_during_async_authentication_retains_peer_facts`: accepted route0,
  eof=false returns the reserved original peer error403; the old fixture asserts
  ConnectionAborted. Its assertion awaits the reviewed cutover.
- `build-slot cargo clippy --lib --tests --locked -- -D warnings`: exit 0.
- `build-slot cargo fmt --all --check`: exit 0. Include-generated output is
  separately formatted by `build-slot rustfmt --edition 2024 src/generated/channel.rs`,
  exit 0.
- Diagnostic isolation:
  `build-slot cargo test --features tokio --locked --test remote_close_observer --test supplied_driver --no-fail-fast -- connection_close_context_precedes_rejection_effects close_during_async_authentication_retains_peer_facts --nocapture`:
  exit 101, both selected tests failed as described above. Temporary diagnostic
  messages identified the routes and were removed; no assertion was weakened.

The earlier combined attempt exited 101 before running tests: stale Promise
import and private poison-field access in the retained #369 unit fixture, the
new cancellation control's missing Error argument, plus an unused ErrorKind
import. These integration errors were corrected against the existing public
Promise and private shared FrameErrorContext; no production mechanism or
visibility was added. That attempt's strict Clippy exited 101 and fmt exited 0;
the later strict result above supersedes only those compile errors.
RabbitMQ workspace integration remains not run without a broker. Boundless's
actual-wire T10 schedules and the final combined-tip rerun remain outstanding.


### READY-page fixture reconciliation and final combined WIP gate

Source base: `50e32cfd1d0fbdec4fad0049308dece77b3aa22f`, descendant of
`9663115`; the two fixture changes are committed with this evidence. Platform:
macOS arm64, Rust 1.97.0, `CARGO_INCREMENTAL=0`. No production path or runtime
policy changes in this fixture follow-up.

Transportless unit fixtures now complete their own admitted channel-zero CloseOk
write using the existing Frames/FrameSending completion route. Normal200/599
ends are Closed without an Error event; error320/406 retain their original
Error event and facts. The async-auth fixture expects the #369 reserved original
peer403 for accepted Connection.Close. Its EOF arm waits for the synchronous
receive observer before exposing EOF, so it actually tests Close then EOF.
Rejected routes retain their native ConnectionAborted expectations. No observer
gate waits in production, and no Boundless test-wait dependency was added.

- `build-slot cargo test --lib --test supplied_driver --features tokio --locked --no-fail-fast -- remote_connection_close_reaches_channels_and_pending_completions remote_close_completes_an_abandoned_handshake_with_its_peer_facts close_during_async_authentication_retains_peer_facts`:
  exit 0, two unit tests and one supplied-driver test passed.
- `build-slot cargo clippy --lib --tests --locked -- -D warnings`: exit 0.
- `build-slot cargo fmt --all`: exit 0; `build-slot cargo fmt --all --check`:
  exit 0.
- `build-slot cargo test --lib --test connection_close --test remote_close_observer --test supplied_driver --features tokio --locked --no-fail-fast`:
  exit 101. Library 65 passed; connection_close eight passed; observer five
  passed/one failed; supplied_driver eleven passed. Zero ignored. The #369
  `frames::close_ok_tests` test and all actual accepted CloseOk schedules ran.
  The sole failure is `connection_close_context_precedes_rejection_effects`,
  rejected=true: reading local Connection.Close503 fails with
  `Custom { kind: UnexpectedEof, error: "early eof" }` at
  tests/remote_close_observer.rs:97, followed by JoinError::Panic at :441.
  Accepted CloseOk and all retained method/context assertions pass. The required
  rejected-wire assertion remains unchanged; no EOF substitute or native
  rejection repair is included. This remains an incomplete gate.

Earlier fixture attempts are historical failures: the first completion adapter
accessed private FrameEntry fields (compile exit101); its corrected public
Deref/completion adapter passed both units. Before the EOF receive witness, the
authentication arm intermittently returned ConnectionAborted; the diagnostic
rerun passed but did not settle the ordering. The deterministic observer witness
above supersedes that fixture schedule. The first combined-run coordinator had
a Python NameError and exited1 before invoking Cargo; the corrected command
produced the combined result above. RabbitMQ workspace integration remains
NOT RUN without a broker.

## Current checkpoint: W5d/W4d completion ownership with landed #378 (2026-10-27)

Reviewed combined source revision: 71564e829bb74666d49e7bf4d7391f9ff9606c07.
All earlier await_reply checkpoint descriptions above are historical and superseded
by this completion-owner decision; their commands and results remain historical.

Rebased the observer line onto 355458c7fd33f2bbd7e6de28b10b4898ad31284e.
Keep #378's shared rejection admission, bounded Close write, genuine completed
error precedence and #369's CloseOk-only poison admission. The
shutdown guard precedes channel receiver effects. Rejected Connection.Close
keeps the observed envelope on the same original ProtocolViolation handed to the
one reject_frame_error checkpoint; it does not queue the old unowned Close path.

Owner decision: move the reply verdict from async await_reply to the completion
owner. InternalRPCHandle::reply/reply_on privately construct the six RPC routes'
Completion with the actual connection status, scope and existing FrameErrorContext
(channel zero for connection operations, actual channel for Ack/Nack/Reject).
Promise State::complete is the once-only decision checkpoint. Its private
ReplyOutcome distinguishes Completed(Result<T>) from Abandoned. Only last-resolver
Drop and full retirement construct Abandoned; only that variant reads the reserved
rejection. Completed success and genuine errors, including BrokenPipe, pass unchanged.
Ordinary abandonment retains its previous error and the original Close envelope.
The retained FrameErrorContext also supplies facts when a reply is constructed after
RPC exit, before any command can retain its envelope. No public Error variant changes.

The existing TaskScope tracks weak reply-retirement registrations. Shared completion
owns each live registration and releases it at completion; new registration prunes
dead weak entries. The registry retains neither completed replies nor their payloads.
Stop and last-guard release mark retirement under the scope mutex, then decide all
remaining replies outside that mutex before reporting drained. Each decision takes
the same promise completion mutex as a producer, so a completed result cannot be
replaced. No sink runs under the scope/completion mutex. with_sink and map consume
only the decided Result, synchronously and without a new task. await_reply is now a
test-only plain wait with the original inter-poll schedule probe; it makes no verdict.

Evidence: Darwin arm64, Rust 1.98.1. The commands below ran the working source
subsequently committed as reviewed combined revision 71564e829bb74666d49e7bf4d7391f9ff9606c07;
the checkout parent during those commands was 0bde3a3. These recorded commands and
results are retained as historical execution evidence for that reviewed source. All Cargo
commands use build-slot, CARGO_INCREMENTAL=0 and this checkout's target.

- Without owner-side reservation/registration, `cargo test --no-default-features
  --features tokio,smol --locked --lib internal_rpc::tests::owner_ -- --nocapture`:
  exit101, all four new receiver/sink matrix tests fail. Completed success, ordinary
  error and genuine BrokenPipe are controls; abandonment returns BrokenPipe and
  unresolved retirement fails the deterministic ready-result probe. Fixed source
  was restored immediately; no sleep or timeout makes those failures pass.
- `cargo test --no-default-features --features tokio,smol --locked --lib
  internal_rpc::tests::`: exit0 three final runs, 14 tests each. The four #378
  regressions keep their assertions; only construction plumbing uses the owner.
  New matrices cover native Completion and with_sink/map, completed success/error,
  genuine BrokenPipe, resolver loss, full retirement with a live resolver and
  construction after retirement. The held producer proves stopping alone cannot
  cancel a reply before its final task poll.
- Combined `cargo test --no-default-features --features tokio,smol --locked --lib
  --test connection_close --test remote_close_observer --test supplied_driver
  --no-fail-fast`: exit0, 77+16+6+11=110 tests, zero ignored. Includes all #369/#378
  actual-wire controls and W5d accepted/rejected observer schedules. Its initial
  exit101 (76/77 library tests, every integration passing) exposed the after-exit
  envelope ordering above; the unchanged assertion now passes.
- `cargo build --no-default-features --features tokio,smol --locked`: exit0.
- `cargo clippy --no-default-features --features tokio,smol --locked --lib --tests
  -- -D warnings`: final exit0. Initial exit101 named two redundant qualifications
  in channels.rs introduced by combining imports; corrected without a waiver.
- `cargo fmt --all --check`: exit0.
- `LAPIN_CODEGEN_DIR=src/generated cargo build --no-default-features --features
  tokio,smol,codegen-internal --locked` and `rustfmt --edition 2024
  src/generated/channel.rs`: exit0 each, generated output unchanged.
- Initial compile exit101: two carried test fixtures lacked the new shared-status
  constructor argument. Both now pass that same existing status, with no extra owner.
  RabbitMQ workspace integration is not run here, as instructed for W5d without a broker.


### Documentation reconciliation after W5d code re-review (2026-10-27)

Reason: remove contradictory current-checkpoint/receive-order descriptions while
retaining the actual historical commands and results. Reviewed combined source
revision: 71564e829bb74666d49e7bf4d7391f9ff9606c07. This reconciliation changes
PATCHES.md only; all native source remains byte-identical to that reviewed source.
The current checkpoint is Promise State::complete for receivers, sinks and map;
the current receive sequence is pure validation, capture/context retention, effects.
The earlier await_reply checkpoint and pre-#378 source coordinates are historical
and superseded, not a second completion route. No historical command/result is
removed or promoted to a new run.

Documentation verification: Darwin arm64, `git diff --check` exit0; native source
diff against the reviewed combined revision is empty (exit0). No native regression
rerun is claimed for this documentation-only change. Existing combined-regression
commands/results above remain evidence on their explicitly named source revisions.


## W4d: independently owned Publish receipts at admission (2026-10-28)

Source revision: d5c08eb7ba0d148159077cdf8b3c2d722dff8a59, descendant of
b58f943db3c0ed121b8eae7b269c60a34a86be9d. Platform: Darwin arm64, rustc 1.97.0.
The following documentation commit changes no native source.

`basic_publish_split_completion` transfers the frame-write and individual broker
confirmation receivers together. It extracts `PublisherConfirm::into_completion`
before invoking the original generation-checked body-frame admission. A failed
write therefore cannot drop its captured PublisherConfirm into the legacy
aggregate drain. The private write helper preserves frame construction, generation
admission and enqueue order. The legacy public entry still maps successful writes
to its original PublisherConfirm; confirms-disabled stays NotRequested. The new
entry is generated from the publish metadata/template. No verdict, retry, recovery,
limit, Close observer or allocation-account policy changed.

All compile/test commands below ran through build-slot with the checkout's own
target and local fork resolution; incremental compilation stayed enabled.

- `cargo build --no-default-features --features tokio,smol,codegen-internal --locked`:
  exit 0, generated the API. A second generation into a fresh output directory,
  followed by rustfmt and byte comparison with src/generated/channel.rs, exited 0.
- `cargo test --no-default-features --features tokio,smol --locked --lib --
  channel::completion_tests:: promise::tests:: internal_rpc::tests:: task_scope::tests::`:
  final exit 0, 30 passed. New tests drive actual frame write completion independently
  of Ack/Nack, with/without returned-message reservations, both result orders,
  failed writes, confirms disabled and legacy drain. Generation refusal queues
  no publication and its real RPC error owner settles the registered confirm.
  Existing resolver-abandonment, reserved rejection and completed-result controls
  retain their assertions.
- `cargo test --no-default-features --features tokio,smol --locked
  --test connection_close --test remote_close_observer --test supplied_driver
  --no-fail-fast`: exit 0; 16 + 6 + 11 = 33 passed.
- `cargo clippy --no-default-features --features tokio,smol --locked --lib --tests
  -- -D warnings`: exit 0.
- `cargo fmt --all` and `cargo fmt --all --check`: exit 0 each.
- `git diff --check`: exit 0. No broker-dependent integration run is claimed.

Historical first targeted run exited 101: the new fixture assumed three frames
while unnegotiated frame_max split each payload byte; its generation-refusal
fixture also omitted the negotiated channel maximum. The narrowed second run
exited 101 only for that missing channel maximum. The fixture now drives and
checks actual write/confirm results without assuming a frame count, and sets
the negotiated maximum before constructing the native channels. The final run
above covers both corrections. Initial generation launches before this source
compiled were stopped in the slot wrapper (exit 143): one had an incorrect PATH,
and the corrected launch waited behind a lane. Neither ran Cargo.

## Remove unused confirmation drain and completion probes (plan M27/L17)

W14c uses W4d's individual split write/confirm receivers. The second abandoned
confirmation drain and the public Completion close/take probes had no callers
in Boundless at f625bc9d or land/w17 b95cda9e; current main d49d24a8 was also
checked. They and their dedicated assertions are removed. Native ingress tests
use the existing private probe; the completion arbitration test awaits its ready
answer through Future and drops its pending receiver.

The legacy returned-message path now matches upstream v4.11.0 (0dc84fc1):
registration processes an already-ready confirmation into returned messages,
retains only pending confirmations for wait_for_confirms, and channel error
clears abandoned receivers after rejecting pending resolvers. Receive-budget
reservations and payload-free logging remain the only differences in
returned_messages.rs. Acknowledgement reset still rejects the last waiter before
reusing tags. Split write/confirm admission and tag correlation are unchanged;
their individual receivers never enter this legacy drain. Error completion,
last-resolver drop and receiver Drop/sink arbitration still share the private
State::complete checkpoint. No new completion, retry or recovery path is added.

Validation on Darwin arm64, all Cargo commands through build-slot, with
--locked --no-default-features --features tokio,smol and incremental configuration
unset:

- `cargo test --lib -- acknowledgement::tests:: promise::tests::
  channel::completion_tests:: channels::ingress_tests:: internal_rpc::tests::
  task_scope::tests::`: exit 0, 37 passed. Retained controls cover Ack/Nack,
  returned-body reservations, independent write failures, generation refusal,
  resolver loss, committed errors and one sink handoff.
- `cargo test --test supplied_driver --test connection_close
  --test remote_close_observer --no-fail-fast`: exit 0, 33 passed.
- `cargo test --test publisher_confirms -- connection`: exit 0, 1 passed against
  an owned isolated RabbitMQ 4.3.5; includes the legacy wait_for_confirms path.
- `cargo check --all-targets` and `cargo clippy --all-targets -- -D warnings`:
  exit 0 each. No lint suppression.
- `cargo fmt --all`, `cargo fmt --all --check` and `git diff --check`: exit 0
  each. Templates and generated source are unchanged.

Initial unit/integration/check/Clippy attempts exited 101 before compilation:
the machine's sccache rejects an explicitly set CARGO_INCREMENTAL=1. Retrying
with it unset, as the build guidance permits, produced the passing results above.
The Boundless pin update remains deferred until W17 lands.

## Refuse an unoffered mechanism or locale (Boundless #461 and #2515)

Connection.Start lists the SASL mechanisms the server accepts. lapin compared
the provider's mechanism with that list and only logged a mismatch
(`unsupported mechanism`), then sent Start-Ok with the unoffered mechanism. The
server then closed the connection, and the caller saw a bare I/O abort with
nothing saying which capability was missing.

The original #461 patch rejected a missing mechanism but inherited
upstream's whitespace split and log-only locale check. Upstream 4.13.1
(b26ca483) still logs and continues on both mismatches.
[PR 504](https://github.com/amqp-rs/lapin/pull/504) leaves both the split
and locale handling unchanged. No separate upstream report for #2515 by
owner decision. Recheck at each upgrade and retire this patch when
upstream checks both selections before authentication and exposes the
refused offer.

Connection.Start lists are delimited by spaces. Compare tokens as bytes
in `Channel::on_connection_start_received`. Otherwise a tab can manufacture
an offer and a locale mismatch can send credentials before the broker
refuses Start-Ok. The authentication task returns UnsupportedMechanism
first, otherwise UnsupportedLocale, through AuthenticationGuard::finish
before asking the provider. This keeps the provider error, cancellation,
timeout and shutdown paths. Both refusals are terminal with no retry.
Display names only the configured selection. Equality includes the
selection and the received Start. Share that Start so Boundless's
amqp091::Native::lapin can attach its fields to peer_capability_missing
without copying the field table on each error clone.

`start_requires_space_delimited_mechanism_and_locale_before_authentication`
in supplied_driver covers tabs, a nonbreaking space, repeated spaces and
a missing locale. A provider that panics on use, the typed failure and an
eight-byte wire total distinguish refusal before authentication from a
later broker rejection.

- **Mature clients:** all refuse before Start-Ok.
  - amqp091-go `openStart` returns `ErrSASL`.
  - rabbitmq-java-client `AMQConnection.start` and rabbitmq-dotnet-client
    `GetAuthMechanismFactory` throw `IOException("No compatible
    authentication mechanism found …")`.
  - pika `_get_credentials` raises `AuthenticationError`.
  - amqplib `onStart` bails with "SASL mechanism … is not provided by the
    server".

Regression: `an_unoffered_mechanism_fails_the_handshake_before_start_ok` in
`tests/supplied_driver.rs`. A scripted Start offers only `EXTERNAL` to a PLAIN
provider whose starter panics. The test asserts the typed error and its
`Display`, and that only the 8-byte protocol header was written.

Validation on Darwin arm64, through build-slot, with `--locked
--no-default-features --features tokio`:
- `cargo test --lib --test supplied_driver --test connection_retry`: exit 0;
  78 unit, 12 supplied-driver and 3 retry tests passed.
- Negative control, with `src/channel.rs` reverted and the new variant kept:
  `cargo test --test supplied_driver an_unoffered_mechanism` exited 101. The
  provider was asked, and Start-Ok was written.
- `cargo clippy --lib --test supplied_driver --test connection_retry -- -D
  warnings`: exit 0.
- `cargo fmt --all --check`: exit 0.

## Install the split confirmation sink at admission (Boundless #799)

Source revision: f9bb32ba4e5b72c20b7e669dc539a62a7c6d40e7. Platform: Darwin
arm64. The following documentation commit changes no native source.

`basic_publish_split_completion` returned the confirmation `Completion` after
it had queued the publication's frames, and Boundless installed its sink only
after its own dispatch bookkeeping. An Ack or Nack the I/O thread processed in
between was stored in the promise. A normal Connection.Close processed next
ended the embedding application's generation first, so the stored Ack, handed
to the sink when it was installed later, lost to that end: a confirmation the
broker sent before closing normally was answered as `protocol_closed`.

The split entry now takes the caller's confirmation sink and installs it on
the registered `PublisherConfirm` (`before_basic_publish`) before
`send_method_frame_with_body_completion` queues the frames. It returns only the
write receiver. An Ack or Nack therefore reaches the sink on the I/O thread in
wire order, before a later frame such as a Connection.Close is processed. If
the generation check refuses the admission, the registered confirmation reaches
the sink as that refusal (`StaleGeneration`), never as a peer confirmation; a
disconnected channel refuses before registering and drops the sink unused.
The template (`templates/channel.rs`) and the generated
`src/generated/channel.rs` change together; `regen-code.sh` produced the
generated source.

What upstream does: lapin v4.11.0's `basic_publish` registers the
`PublisherConfirm` in `before_basic_publish`, sends, and returns the confirm
future to the caller, which polls it; there is no sink, and a result that
arrives before the caller polls is kept in the promise. Upstream has no split
entry. amqplib's `ConfirmChannel.publish` likewise registers its confirm
callback in the same synchronous turn as the write.

Regression evidence:
- Boundless `protocols::amqp::tests::ownership::outcomes::an_ack_before_a_normal_close_confirms_while_the_publisher_is_held`
  holds the publisher between admission and bookkeeping while a scripted
  broker sends the Ack and then Connection.Close 200. On the previous pin
  (4cecebe) its outcome is `protocol_closed` (fail); with this patch it is the
  Ack (pass), on macOS arm64, together with Boundless's AMQP module.
- `cargo test --locked --no-default-features --features tokio,smol --lib`:
  exit 0, 78 passed. The split completion tests now hand the sink to the
  entry; the generation-refusal test also asserts the sink receives
  `StaleGeneration`.
- `cargo test --locked --no-default-features --features tokio,smol
  --test supplied_driver --test connection_close --test remote_close_observer
  --test connection_retry --no-fail-fast`: exit 0, 37 passed.
- `cargo clippy --locked --no-default-features --features tokio,smol
  --all-targets -- -D warnings`, `cargo fmt --all --check` and
  `git diff --check`: exit 0 each. No broker-dependent run is claimed.

## Pause reading for room instead of failing a full receive (Boundless #783)

Boundless ADR-0192: a producer that can wait for room waits, and the
connection's reader is such a producer. At `1fd89df` a content header whose
body found the receive budget (`ReceiveLimits.retained_bytes` or
`retained_messages`) full was refused in `Budget::reserve`, and the error
ended the connection through `IoLoop::critical_error`; a connection event that
found the 64-entry event queue full set the connection's error
(`EventQueueMessages`). A consumer the program reads slowly, or 64 retained
returned messages, therefore ended a healthy connection.

The patch keeps lapin's own decisions and adds one: lapin already stops
reading while its receive buffer is full (`can_read`). Now it also stops while
it holds one item that has no room:

- **One held frame.** `Budget::has_room` tells a body with no room now from
  one that can never fit; the latter still reaches `reserve` and its
  `MessageBytes` refusal. Before dispatch, `IoLoop::handle_frames` holds a
  content header with no room instead of dispatching it, and retries it
  first on every pass. While it is held, `can_read` and `can_parse` are
  false. Only the I/O thread reserves, so the check and the reservation do not
  race; the room it waits for always comes, because `retained_bytes` is at
  least `message_bytes`.
- **One held event.** `EventsSender::send` keeps an event that finds the
  queue full in one held slot instead of overflowing; `can_read` and
  `can_parse` are false while it is occupied, so nothing else from the peer
  arrives behind it. Its handler (Blocked, Unblocked, Flow and its FlowOk) has
  already run once. `EventStream::poll_next` moves it into the room a dequeue
  made. A full queue can omit an `Error` copy. The selected connection error
  remains available through `ConnectionStatus::error()`.
- **Wakes.** A dropped `Reservation` wakes the I/O loop through the
  `SocketStateHandle` the budget is bound to in `IoLoop::new`, only when a
  header waits; moving the held event in wakes it through the
  `InternalRPCHandle` the events already bind. Reading resumes with heartbeats
  off and no other input.
- **Heartbeat.** `IoLoop::update_pause` is the one owner of the pause the
  heartbeat sees: while a header or an event is held, the missing-heartbeat
  check in `heartbeat.rs` is skipped, and on resume `last_read` becomes now.
  Without it the peer's heartbeats, unread behind the held item, would end a
  healthy connection with `MissingHeartbeatError`. Outbound heartbeats and all
  writes are unchanged: `can_write` does not depend on `can_read`.

`ResourceLimit::RetainedBytes` and `RetainedMessages` stay in the enum and in
`reserve`, but the I/O loop no longer lets a header reach `reserve` without
room, so lapin no longer answers them.

What upstream does: lapin v4.11.0 reads whenever the socket is readable and
its receive buffer has space (`io_loop.rs` `can_read`), and buffers deliveries
in an unbounded per-consumer queue; it never pauses for a slow consumer and
has no receive budget. Its event queue is unbounded (`flume::unbounded`). Its
missing-heartbeat check (`heartbeat.rs`, `now - last_read > 4 × timeout`) runs
whenever the heartbeat task wakes, and `last_read` moves only on socket reads.
amqplib likewise reads every frame on `'readable'`; RabbitMQ relies on TCP
back-pressure for a client that stops reading.

Regression evidence (macOS arm64):
- `cargo test --locked --no-default-features --features tokio,smol --lib`:
  exit 0, 82 passed, including
  `connection::receive_pause_tests::a_held_delivery_header_resumes_once_a_delivery_is_dropped`
  (a scripted broker; the third header waits while two deliveries are held,
  survives a Basic.Qos write and later passes, and arrives with the QosOk
  behind it once one delivery is dropped),
  `connection::receive_pause_tests::a_held_event_resumes_reading_once_an_event_is_read`
  (70 Unblocked events and a Channel.OpenOk: the 65th is held, and every
  event, then the OpenOk, arrives once the listener reads),
  `limits::tests::a_body_without_room_waits_and_the_release_wakes_the_reader`,
  `events::tests::a_full_event_queue_holds_one_ordinary_event_and_omits_the_error_copy`
  and `heartbeat::tests::a_paused_read_skips_the_missing_heartbeat_check_and_restarts_it_at_resume`.
  At `1fd89df` the same exchanges end the connection: Boundless's RabbitMQ
  reproduction of an unread consumer ended with `limit_exceeded {limit:
  retained_messages}`.
- `cargo test --locked --no-default-features --features tokio,smol
  --test supplied_driver --test connection_close --test remote_close_observer
  --test connection_retry --no-fail-fast`: exit 0, 37 passed.
- `cargo clippy --locked --no-default-features --features tokio --all-targets
  -- -D warnings` and `cargo fmt --check`: exit 0.

## Check what a pause left before sleeping (Boundless #783 review)

At `688ed60` the I/O loop decided to sleep from `can_read` and `can_write`
alone, after its first notification poll. A wake that a release sends (a
dropped delivery, or the program reading a held event) carries no socket
readiness, so when that poll consumed it the loop slept: with a held header
`can_read` stays false until `handle_frames` retries it, and after a held
event the frames already read behind it wait for parsing while the socket
has nothing more to read. With heartbeats off and no other input, reading
never resumed.

`54ba7cd` added `IoLoop::can_resume` to the sleep condition, but read the
event case from `reading_paused`, a snapshot `update_pause` takes after
`handle_frames`. An event read between parsing stopping for the held event
and that snapshot left `reading_paused` false, and the loop slept with whole
frames buffered. `can_resume` now reads only state current at the sleep
check: the held header has room, or no event is held and `frame_buffered`
finds a whole frame (or a header `parse` already refuses for its size).
While a pause stands it is false, and an incomplete frame waits for the
socket, so the loop does not spin.

Every input to the sleep decision, and where it comes from at the check:

| Input | lapin v4.11.0 | Tokio current-thread `park` | Fork now |
|---|---|---|---|
| socket readable | `readable` flag, set by each `SocketEvent::Readable` that `poll_events` or `wait` takes and cleared on `Pending` or an I/O error | driver readiness | same flag, set from the readiness bits; `can_read` is also false while paused (`held_frame`, `events_held`, current) |
| receive space | `receive_buffer`, current | — | same, current |
| writable work | `writable` flag and `has_data()` (frames, send buffer, serialized frames), current | — | same, current |
| connection blocked | `connection_status`, current | — | same, current |
| buffered work | none needed: `handle_frames` parses all it can each pass | run queue `core.tasks.is_empty()`, current | `held_frame` room and `frame_buffered()`, current; `54ba7cd` used the `reading_paused` snapshot |
| keep running | `should_continue()`, current | — | same, plus the fork's `force_stop` check, current |
| the wake itself | `flume::unbounded()` of `SocketEvent` values (`socket_state.rs`); `poll_events` drains each one and applies its readiness, and `wait` blocks for the next, returning at once if one is queued | unpark token | `flume::bounded(1)` of `()` as the notification, with readiness kept separately as bits in an `AtomicU8`; a send sets its bit and tries the one slot, so wakes coalesce; `poll_events` takes the notification and applies every bit, and `wait` returns at once if it is queued |

Upstream never needs the buffered-work row because nothing stops its parsing
before the buffer is exhausted or incomplete; the pause adds that state, and
the fork derives it the way upstream derives `has_data()` and Tokio its run
queue, so a polled wake is never the only record of work.

Regression evidence (macOS arm64):
- `connection::receive_pause_tests::a_release_whose_wake_the_loop_consumed_resumes_a_held_header`
  and `a_read_whose_wake_the_loop_consumed_resumes_parsing_behind_a_held_event`
  hold the loop at the end of the pass that paused (test-only gate,
  `Events::hold_next_paused_pass`); both stall for 60 s at `688ed60`.
  `a_read_before_the_pause_is_recorded_still_resumes_parsing` holds it where
  parsing stops for the held event, before `update_pause`
  (`Events::hold_next_parse_stop`), and reads an event there; it stalls for
  60 s at `54ba7cd`. With the patch all three pass, 20 of 20 times, as do
  all five pause tests.
- `cargo test --locked --no-default-features --features tokio,smol --lib`:
  85 passed; the four integration targets above: 37 passed;
  `cargo clippy --locked --no-default-features --features tokio --all-targets
  -- -D warnings` and `cargo fmt --check`: exit 0.

## Pre-dispatch observation of response and write receipts

The upstream RPC awaits a native promise returned after enqueue. The existing
completion extension can attach a sink afterwards, which leaves a scheduling
gap for a host whose operation reply may close while admission returns.
Bind the original observer to the native frame or internal command before
visibility. Keep resolver scope, rejection, cancellation and late disposal
semantics. Boundless uses this for AMQP 0-9-1 RPC and ending receipts in
`src/protocols/amqp/completion.rs`.

A received channel Close may carry the offending method. The observer gets a
request key only when the exact native resolver is still expecting that method
on the receiving channel and the I/O loop has written the full request frame.
This leaves upstream Close acknowledgement and broadcast behaviour in place.

The internal channel-zero close forwards through the same pre-dispatch binder.
The resolver test covers decoded and channel-implied settlement before admission
returns. The resolver keeps the provenance and outcome in one mutex commit.

Consume prebinds its external Consumer projection before the raw Consumer is
admitted. Both receipts have the same result type. The mapped-dispatch test
exercises native completion before the admission call returns.

### Dispatch keys through mapped Consume receipts

Upstream `0dc84fc1` projects the successful consumer after awaiting the
native Basic.Consume resolver. This fork prebinds the mapped result and can
identify the exact sent request answered by a broker Channel.Close. The
inner resolver now receives the caller's dispatch key, so a correlated
Consume refusal reaches its original grant intake before the channel ends.
The mapped observer still receives the projected native result once.

Regressions: `same_type_mapped_dispatch_observes_the_projected_result` checks
the key at the native expected reply and the mapped answer, and Boundless's
`a_correlated_channel_close_answers_consume_and_ends_its_channel` drives a
scripted broker refusal.

## Typed receive EOF for unfinished input

Upstream manufactures ConnectionAborted after a socket read of zero, including the initial opening exit. The patch reports UnexpectedEof at those two producers after the existing buffered-frame parsing turn. During asynchronous authentication, a physical non-abort I/O failure rejects the existing HandshakeResolver through its weak ConnectionStatus reference before authentication task cancellation can manufacture an abandonment abort. Reserved peer/protocol closes still own completion. Local stop, auth guard abandonment and recovery exhaustion retain their existing causes.

The rule is that a reliable stream ending before required input completes reports a receive cut. The check point is IoLoop::handle_half_closed_connection and initial half_closed exit. Boundless converts its typed native evidence through network::failure and keeps existing answer and end selection. The regressions are protocols::amqp::tests::a_broker_ending_the_connect_fails_it and supplied_driver::eof_during_authentication_ends_handshake_without_explicit_stop, alongside the local-stop and reserved-close controls. These tests are run with the Boundless integration change for #836.

Upstream submission is deferred under the owner's no-GitHub-writes instruction for this batch.

### Public API and upstream comparison

The public IOError(ConnectionAborted) is shared by actual zero reads, local
stop, auth-task abandonment and retry exhaustion. No public predicate identifies
which producer supplied it. During asynchronous authentication the task holds
the handshake resolver outside Frames, so changing the two EOF producers alone
still lets cancellation replace their error with an abandonment abort. These
private owners must retain the observed physical I/O cause; Boundless cannot
recover it from the final public abort or from error text.

Converting zero reads to errors in a supplied stream would bypass the native buffered-frame parsing turn that precedes half-close handling. It also would not reach the pending authentication resolver before task cancellation. The fact therefore belongs at these existing native owners.

Current upstream IoLoop retains ConnectionAborted in both the initial half-close
exit and handle_half_closed_connection, after its buffered-frame parsing turn.
This patch changes only those actual EOF producers. During pending auth it
rejects the existing shared HandshakeResolver before dropping tasks, for physical
non-abort I/O failures. Reserved peer/protocol closes keep that resolver's closing
cause. Explicit stop, abandoned auth and retry-exhaustion fallback retain their
original aborts; retries, frame parsing and close acknowledgements are unchanged.

Regression evidence: at c534dec47e9077270e52c0ea84835852071e7815 on macOS arm64,
connection_retry::{initial_half_close_rejects_when_retries_are_exhausted,
half_close_after_start_rejects_instead_of_replaying_authentication} and supplied_driver::{
eof_during_authentication_ends_handshake_without_explicit_stop,
close_during_async_authentication_retains_peer_facts,
canceled_async_authentication_rejects_handshake_and_drains_resources,
abandoned_native_handshake_completes_to_its_owner_on_stop} all passed. Boundless
protocols::amqp::tests::a_broker_ending_the_connect_fails_it passed as well.

## Bound native memory by actual frames and plain counts (Boundless AMQP 0-9-1 memory batch)

Boundless stops charging AMQP 0-9-1 connections a configured native block and
instead requires every native store that can grow to have a plain limit
(Boundless design `design-amqp.md`, "Native limits" and "Fork work"). Six
patches. Each keeps upstream's code path and changes only the bound.

### Lazy buffers

**Reason.** `IoLoop::new` sized both buffers to `32 × max(FRAME_MIN_SIZE, proposal)` and
`finish_setup` grew them to `32 × negotiated frame_max`. A peer offering 0 to a
client that proposed nothing selects `u32::MAX`, so `finish_setup` asked for two
zero-filled `Vec::resize` calls of about 128 GiB; RabbitMQ's 131,072 offer cost
8 MiB per idle connection. `Buffer::grow` also copied a wrapped tail with
`copy_from_slice` between slices of different lengths, which panics when the
tail is shorter than the growth.

**Check point.** Both buffers start at `FRAME_MIN_SIZE`, which amq-protocol
defines as 8,192 bytes.
`IoLoop::can_read` (the one place that decides whether to read) grows a full
receive buffer whose next frame prefix advertises more than its capacity to
exactly that frame, and only when the prefix is within the frame ceiling
`NegotiatedConfig::frame_ceiling` (see [The frame ceiling](#the-frame-ceiling-review-r1-and-r2)).
The 8,192-byte starting size is an allocation choice, not a limit. A prefix above it is refused by `parse` with `FrameTooLarge`, as
before, and never grows anything. `IoLoop::serialize` grows an empty send
buffer to exactly the next frame's encoded size (`frame_size::frame_bytes`,
measured without allocating it). `Buffer::grow` reserves exactly, linearizes
the data into the new allocation and erases the old one. Buffers never shrink.

**What upstream does.** v4.11.0 has the same eager `32 × frame_size` sizing
and the same `grow` copy. Reads, parsing, `FrameTooLarge`, write order,
`serialized_frames` receipts and rejection on close are unchanged; only how
much backing each buffer has differs.

### Outbound whole-frame admission

**Reason.** Methods and content headers were queued whole with no size check;
only bodies were split at `frame_max − 8`. A Program's long table argument or
header could reach the send buffer above the negotiated size, which the
broker refuses by closing the connection, and with lazy buffers it would size
the send buffer.

**Check point.** `Channel::admit_frames` measures the encoded method frame
(`frame_size::method_frame_bytes`, a counting writer, no allocation) against
the frame ceiling and refuses above it with the new
`ErrorKind::OutboundLimitExceeded { limit: OutboundLimit::FrameBytes,
maximum, observed }`, where `observed` is the whole encoded frame size. Every
generated `*_completion` calls it after building its method and before
anything is queued (template `templates/channel.rs`); this covers Start-Ok and
Secure-Ok against the pre-Tune ceiling. `Channel::admit_publish` measures the
Basic.Publish method and its content header and is public for a caller that
books a publication itself; `basic_publish_completion` and
`basic_publish_split_completion` call it before `before_basic_publish`, so a
refused publication registers no confirmation and takes no delivery tag. The
three completions with a start hook (Connection.Close-Ok, Channel.Close,
Basic.Cancel) run it after the hook; their frames are bounded by short strings
far below the 4,096 minimum ceiling, so their admission cannot refuse. A refusal ends
nothing: no expected reply, no dispatch observer, no channel or connection
error. `OutboundLimitExceeded` is not recoverable.

**What upstream does.** v4.11.0 queues the frame and lets the broker close the
connection. Body fragmentation is unchanged.

### Consumer slots

**Reason.** `Consumers::register` had no count, and a native consumer lives
until lapin deregisters it, including after the embedding application has
dropped its handle (Boundless suppresses the drop's Cancel on supplied
connections).

**Check point.** At most 256 consumers registered or opening per connection
(`limits::CONSUMER_SLOTS`, counter in `NegotiatedConfig::consumer_slots`).
`basic_consume_completion` takes a `ConsumerSlot` before the frame
(`admission_hook` in `templates/lapin.json`); the 257th returns
`OutboundLimitExceeded { Consumers, 256, 257 }` with nothing sent. The slot
travels in the ConsumeOk expectation and then belongs to the consumer-map
entry only (`consumers::Registered`), not to handle clones, so it returns
exactly at deregistration (CancelOk, peer Basic.Cancel, channel or connection
end) or when the expectation fails. Cancel admission and correlation are
unchanged.

**What upstream does.** No count. Registration, deregistration and Cancel
paths are otherwise identical.

### Peer-requested reply count

**Reason.** Replies the peer asks for (CancelOk for `nowait = false`, FlowOk,
Channel.CloseOk) were spawned as tasks with no count. While the broker keeps
the connection blocked or the socket cannot drain, none is written: Boundless
reproduced 20,000 unwritten CancelOk growing the process by more than 2 MiB.

**Check point.** `InternalRPCHandle::spawn_peer_reply`, the only path the
three handlers use, counts a reply from spawn until its frame is written,
rejected or its task is dropped. The 257th ends the connection with
`ResourceLimitExceeded { InternalRpcQueueMessages, 256, Some(257) }`. Reading
is not paused instead: a paused reader would never read Connection.Unblocked,
and the missing-heartbeat check is suspended while paused.

**What upstream does.** Spawns each reply with no bound. Connection.Close-Ok
keeps its own lifecycle path.

### Heartbeat dedupe

**Reason.** One `SendHeartbeat` per interval queued a heartbeat frame even
when the previous one was still unwritten, so blocked writes accumulated them.

**Check point.** The `SendHeartbeat` handler skips while the previous
heartbeat frame is unwritten. The guard clears when that frame is written or
rejected, or its task is dropped, so it belongs to its generation.

**What upstream does.** Queues one per interval regardless. The heartbeat
interval, the missing-heartbeat check and the pause rule are unchanged.

### First connection error

**Reason.** A full event queue can omit the connection error notification.
An embedder needs the selected error independently of event delivery.

**Check point.** `ConnectionStatus::error()` is the connection's selected
end, recorded before the error event is published; [The selected connection
end and pending replies](#the-selected-connection-end-and-pending-replies-review-r1-and-r2)
lists where it is selected and who reads it. A new connection attempt or
reconnect clears it.

**What upstream does.** No record; the event and the state transition are
otherwise unchanged.

### The frame ceiling (review r1 and r2)

**Reason.** `frame_ceiling()` returned at least amq-protocol's
`FRAME_MIN_SIZE` (8,192) and `set_frame_max` rounded a lower peer offer up to
it, while TuneOk, Info and body fragmentation used the negotiated value and
the consumed-length check used the raw proposal. With a 4,096 proposal or
offer, frames between 4,096 and 8,192 passed outbound admission and the
incoming prefix check, before Tune (StartOk, SecureOk, Start) and after it,
although the agreed size, or AMQP 0-9-1's frame-min-size before Tune, is
4,096.

**Check point.** One value, `NegotiatedConfig::frame_ceiling() =
max(4096, frame_max)`, governs all but incoming content headers (see 4.13.1 below) when a frame size is enforced or a
buffer grows, before and after Tune: `Channel::admit_frames` (every
generated method completion, StartOk and SecureOk included),
`Channel::admit_publish`, body fragmentation (`frame_ceiling − 8`), the
incoming prefix check in `IoLoop::parse` (the consumed-length check after
parsing read the same declared length and is deleted, W11e),
`IoLoop::frame_buffered`, receive growth in `IoLoop::grow_for_next_frame`;
send growth follows admitted frames. Before Tune `frame_max` is the
proposal, which `NegotiatedConfig::new` raises to 4,096 when it is nonzero
and lower, and 0 when omitted, so the pre-Tune ceiling is the proposal or the
protocol minimum. From Tune on it is the negotiated value TuneOk and Info
report: `set_frame_max` clamps at 4,096, and a 0 offer against a 0 proposal
selects `u32::MAX`. Buffers start at 8,192 bytes.

**What upstream does.** v4.11.0 clamps a negotiated `frame_max` to
`FRAME_MIN_SIZE` (8,192), has no outbound check and compares incoming frames
with the raw `frame_max`. amqplib (`lib/connection.js`) and amqp091-go
(`spec091.go`, `FrameMinSize = 4096`) use 4,096 as the protocol minimum and
send the negotiated value; RabbitMQ's reader accepts frames up to 4,096
(plus its framing tolerance) before Tune.

### The selected connection end and pending replies (review r1 and r2)

**Reason.** lapin answered a connection's waiters with whichever error each
path held: `critical_error` passed its own transport or state error to the
handshake resolver, the serialized write receipts and the driver result, and
a later error could replace the first in the record's absence. A limit lapin
raised while dispatching a frame was only applied later on the RPC worker,
so a Connection.Close already read behind it was still dispatched, its
observer accepted it and the embedder booked a peer end, while lapin's own
record and waiters reported the limit. `clear_serialized_frames` also
attached a Close captured after the first error to it.

**Check point.** `ConnectionStatus` holds the connection's selected end
(`error()`). It is selected once, first wins, under the shutdown guard that
frame dispatch holds: a frame rejection at `admit_rejection`, an accepted
peer Connection.Close at `on_connection_close_received`, the peer-reply limit
at `InternalRPCHandle::spawn_peer_reply` (whose callers are all received-frame
handlers), and any other error when `set_error_state` enters Error.
`Channels::handle_frame` dispatches no frame once an end is selected
(after its existing rejection branch), so no later peer Close reaches its
observer. A handshake resolver held by the authentication guard can receive
`ConnectionAborted` when the guard drops. The following paths use the selected
end when rejecting pending work:
`Channels::apply_connection_error` (handshake, pending replies, event,
channels, consumers and confirmations), `set_connection_closed`,
`init_connection_shutdown`, `IoLoop::critical_error` (handshake resolver,
serialized receipts and its result), `clear_serialized_frames` (without
re-attaching a later Close) and every `Err` the I/O thread returns to
`ConnectionDriver::join`, the half-close and retry-exhaustion exits included.
A loop that stops because another thread applied the error returns `Ok(())`,
as upstream. A refused rejection answers with the selected end.

**Not guaranteed.** Some errors are selected where they are raised and applied
later: the peer-reply limit is selected during frame dispatch and applied on
the RPC worker. Between selection and application the connection is still
Connected, and a write the socket accepts in that interval completes as
written: its receipt resolves successfully rather than with the selected end.
Without publisher confirms a written publication therefore says only that its
frames were handed to the connection. amqp091-go and the RabbitMQ Java client
also complete writes already past their check once they decide the connection
is dead; confirms are the protocol's outcome signal.

**What upstream does.** v4.11.0 keeps no selected end: each path answers
with the error it received, applies a raised limit only on the worker, and
dispatches buffered frames after the connection errored.

### Boundless code relying on these patches

- `protocols::amqp` maps `OutboundLimitExceeded` to `limit_exceeded /
  amqp091_frame_bytes` and `amqp091_consumers` on the operation, outside the
  physical-error set, and calls `Channel::admit_publish` before booking a
  publication.
- `ConnectionErrors::event` books `ConnectionStatus::error()` as an errored
  connection's end; every other Boundless booking of a connection end either
  converts an error lapin answered with that selected end or is its
  `CloseObserver`, which lapin calls only before an end is selected.
- The native limits and their values are listed in Boundless's AMQP guide.

### Regression evidence

Code at `477c764`, macOS arm64, through the Boundless pool:

- `cargo nextest run --no-default-features --features tokio,smol --lib
  --test supplied_driver --test connection_close --test remote_close_observer
  --test connection_retry --no-fail-fast` (run `rt-4642807531764273840ca7abe43e55a4`):
  exit 0, 139 passed. New tests:
  - `frame_size::tests::measures_what_the_generator_writes`;
  - `buffer::tests::growth_linearizes_a_wrapped_tail_of_any_length` and
    `growth_of_a_full_buffer_keeps_every_byte` (the wrapped-tail copy that
    panics at `a939740`);
  - `connection_status::tests::the_first_applied_error_is_recorded_with_the_transition_and_kept`;
  - in `connection::memory_limit_tests`, each against a scripted TCP peer:
    `an_idle_connection_keeps_minimum_buffers_whatever_it_negotiates`
    (16 MiB negotiated, both buffers stay 8,192);
    `a_large_frame_after_an_earlier_one_grows_the_buffer_to_exactly_its_size`
    (a ~200 KB header behind a GetOk in one write);
    `an_oversized_frame_prefix_is_refused_without_growth` and
    `a_lower_tune_offer_governs_before_open_ok` (`FrameTooLarge {8192, 9000}`);
    `bodies_fragment_and_reassemble_across_smaller_buffers` (100 KB both ways,
    buffers stay 8,192);
    `outbound_frames_over_the_ceiling_are_refused_before_anything_is_sent`
    (8,193-byte declare and header refused, nothing written, no delivery tag
    taken; 8,192 sent and acked);
    `a_start_ok_over_the_pre_tune_ceiling_fails_the_handshake_locally`;
    `consumer_slots_bound_registered_consumers_and_follow_deregistration`
    (257th refused with no frame; CancelOk, peer Basic.Cancel and channel
    close return slots while handles are kept);
    `peer_replies_wait_while_blocked_and_drain_after_unblocked` (256) and
    `the_257th_outstanding_peer_reply_ends_the_connection`;
    `one_heartbeat_waits_while_writes_are_blocked`.
- The same `memory_limit_tests` with `--stress-count 10`
  (run `rt-70bcfdb019404fe1bdb26e54b1127349`): exit 0, 10/10.
- `cargo clippy --no-default-features --features tokio,smol --all-targets --
  -D warnings` (run `rt-13b1ba3cbc4f4699a17bcc636955abf6`): exit 0 with two
  lints already failing at `a939740` silenced in the checked copy only
  (`unused_qualifications` at `channels.rs` `apply_connection_error`'s
  IOError match, `must_use_candidate` on `DispatchKey::same`).
- `cargo fmt --check`: the only difference is `promise.rs`'s
  `map_dispatch` test, unchanged since `a939740`.

Code at `daa54fe` (review rounds r1 to r5: the frame ceiling and the
selected end), through the Boundless pool, the same `cargo nextest run`
command: Linux x86_64 (run `rt-d413c288b3c5458e91a488f745f0f16b`) and macOS
arm64 (run `rt-aca783e7c26e4c209ee4f820ba678794`), each exit 0, 142 passed.
New or changed tests in `connection::memory_limit_tests`:
`a_lower_tune_offer_governs_before_open_ok` and
`outbound_frames_over_the_ceiling_are_refused_before_anything_is_sent`
(offers 8,192 and 4,096 and a 4,096 proposal against a 0 offer: one byte over
the agreed size refused, exactly that size sent, sibling work completes);
`a_start_ok_over_the_pre_tune_ceiling_fails_the_handshake_locally` (omitted,
4,096, 1,024 and 131,072 proposals; a StartOk between 4,096 and 8,192 is
refused before it is written);
`an_incoming_frame_over_a_low_proposal_is_refused_before_tune`;
`a_close_read_behind_the_reply_limit_is_not_dispatched` (the observer is never
called and the end is the limit); and
`a_serialized_write_is_answered_with_the_selected_end`. In `supplied_driver`,
`close_during_async_authentication_retains_peer_facts` now expects the
accepted Close, the selected end, as the driver's result.

## Incarnation-bound consumer retirement

Boundless needs to cancel a consumer whose Reply was released or failed even
while its unread deliveries fill the connection's receive window. Managed
Cancel captures the registered Consumer and joins the one pending native
exchange. CancelOk validates the tag from that exchange and removes only its
captured consumer. The peer Cancel handler retires the registered consumer
and independently writes its own acknowledgement. The retirement witness
remains readable after the registry removes the slot.

Upstream v4.11.0 routes CancelOk by method and deregisters by the reply's
tag. Its external Consumer drop sends an ordinary tag-addressed Cancel for an
active handle. The supplied connector already suppresses that drop. The new
managed operation keeps it suppressed and retains ordinary tag-addressed and
no-wait entry points for other connectors. No-wait settles its own local
receipt without consuming an outstanding synchronous CancelOk expectation.

Basic.Deliver binds the original consumer through its header and body.
Abandonment drops the current delivery and queued local copies and wakes the
reader. Headers for the abandoned consumer still validate message size and
content sequence. Their discarded bodies need no retained slots. The
`receive_pause_tests` regressions check a held header whose native slots
belong to another consumer, and a crossing Cancel with tag reuse and two
observers of the same exchange.

The managed observer also distinguishes a peer retirement before Cancel
admission from settlement of an admitted Cancel. The consumer keeps its
peer-retirement origin after deregistration. The registry checks for an
existing exchange first so a crossing peer Cancel never settles its reply.
Upstream's tag-based Cancel resolves through the actual CancelOk (or its
explicit no-wait mode), while its broker Cancel deregisters separately.
The tag-reuse regression also retires the replacement by peer Cancel and
checks that a later managed call reports retirement without sending a frame.

## Publish the applied connection failure independently of events (Boundless #1081)

At `e3598b7d` applying the physical error could submit an extra
`EventQueueMessages` failure and publish it ahead of ordinary queued events.
More importantly, an owner waiting to append an ordinary event had no way to
learn the original error until it could read from the native event lane.
Upstream lapin v4.13.0 broadcasts connection errors through an unbounded event
queue and a pending broadcast deque. It does not make a full listener queue
an independent connection error.

`Channels::apply_connection_error` now selects or reuses the first error
under the existing shutdown guard and offers it to the observer installed by
`ConnectionProperties::with_connection_error_observer`. The state lock is
released before the callback, and the callback runs before the Error state
and pending operation failures are visible. Existing frame rejection and
broker Close selection stay in place. The callback performs no native writes.

The ordinary native event queue still holds 64 events and one waiting event.
Two end paths can submit an optional `Event::Error` independently of the
reader. `Channels::apply_connection_error` copies the selected physical error.
The peer-reply worker's `Channel::on_channel_close_ok_sent` copies an errored
broker Channel.Close after admitting its CloseOk. `EventsSender::send` can omit
either copy when the FIFO is full or an ordinary event is already held.
There is no synthetic event-queue error or extra RPC submission. The physical
error remains available through `ConnectionStatus::error`. A channel's
`RemoteCloseObserver` sees the actual close during native receive, and the
peer-reply worker owns the CloseOk independently of notification admission.

Boundless's
`protocols::amqp::tests::a_full_native_event_queue_can_omit_the_notice_of_a_peer_channel_close`
fills the native FIFO and verifies the wire CloseOk, the retained peer error
on the affected channel, the next observation after the accepted prefix,
and new channel work on the same physical connection.

Regression coverage lives in
`internal_rpc::tests::applied_failure_bypasses_a_full_event_queue_before_native_refusals`
and `events::tests::a_full_event_queue_holds_one_ordinary_event_and_omits_the_error_copy`.
They cover the selected broken-pipe error, outstanding native write, once-only
notification, and ordered native queue prefix.

On Windows x86_64, pinned nextest ran the library and the supplied-driver,
connection-close, remote-close-observer and connection-retry integrations:
145 passed. The workspace check later reached Windows' plain-text checkout
of three symlinked example tests. The nextest selection above had already
completed with exit 0.

The supplied driver's explicit stop and the I/O owner's no-verdict drop
fallback use the same application checkpoint without offering a new error to
the observer. They still release pending native operations with the existing
ConnectionAborted sentinel. A selected native error is still offered,
including a ConnectionAborted returned by the real transport. Upstream has no
applied-end observer, and its ordinary waiter teardown remains the model for
the local fallback. Boundless's inherited-cancellation and aborted-open
fixtures distinguish its local stop from a genuine physical loss.
`internal_rpc::tests::a_supplied_driver_stop_releases_waiters_without_an_observed_failure`
drives both sources while a native write is pending.

## G21 receipts

### Consumer retirement

Boundless `src/protocols/amqp/completion.rs` needs retirement to reach the
release owner even while its observer is parked. Upstream has no exact
Cancel exchange or retirement receipt, including in v4.13.0. Attach the
optional sink at registration. A revoked issue fails with StaleGeneration
before dispatch. Otherwise only the first exact issue transfers the sink.
Peer deregistration, replacement and channel drains settle a still-held sink
before notification. After issue the original exchange delivers its result
and implied shutdown cause before waking joiners. Ordinary cancellation,
recovery, timeouts and error delivery retain their existing behavior.

The `retirement_sink` tests in `src/consumer.rs` and
`src/connection/receive_pause_tests.rs` exercise revoked and synchronous
issue, channel drains, shutdown, peer cancellation before and after issue,
joined observers and tag reuse on a supplied peer.

### Publish without confirms

Bind the dispatch observer to the split write resolver after generation
validation and before queueing the frames. Boundless uses this in
`src/protocols/amqp/publish.rs` to settle recovery at the Written receipt
in `src/protocols/amqp/completion.rs`. A blocked write can hold the shared
connection turn after the caller leaves. A completed write must end that
wait even if the submitting task pauses before attaching a receiver.
Reporting and join still consume both the write and confirmation results.

Upstream still resolves the write on the final frame. Queueing and
`NotRequested` do not prove write progress. Confirming publication and
ordinary receivers keep their existing behavior. The split publish test in
`src/channel/completion_tests.rs` holds flow off through a write failure
and completes a separate write before dispatch returns.

## Channel flow and close on 4.13.0

[Upstream report #503](https://github.com/amqp-rs/lapin/issues/503)

Boundless `src/protocols/amqp/completion.rs` sends Close to interrupt a
publication. `src/protocols/amqp/publish.rs` waits for separate write and
confirmation receipts. Upstream queues both local Close and the required
peer CloseOk behind a paused publish. Neither can finish without a resume.
Even with no publish, a local close leaves the pause on the wire number,
so its next channel can wait forever for a resume the peer never owes.

The first peer-close patch cleared the pause before queuing CloseOk.
A publisher already past the initial state check could then enqueue in
that gap. Both publish entries now hold the channel state read lock from
their final check through enqueue. Closing takes the write lock first,
so a publication either enters before retirement or fails its write.
A confirmation registered after the final drain also receives the end.
Generation mismatch still fails the connection.

Both close paths retire deferred work and flow state before sending the
close method. Reject queued writes with the peer error or the local channel
state error. Keep FlowOk and CancelOk and finish started content.
Discard a crossing Flow after Close as AMQP 0-9-1 requires. Other channels,
close handshakes, cancellation, timeouts and reconnect policy stay unchanged.

Upstream 4.13.0 defers Basic.CancelOk behind a paused publication.
The peer can wait for that reply before resuming. Rejecting the queued
reply at channel close also fails the connection through the internal RPC
task. Boundless `src/protocols/amqp/operations.rs` needs the CancelOk write
to progress independently of Publish and the sibling channel to stay live.
Let the reply bypass flow while keeping Program Cancel ordered, the peer
reply bound and actual write failures unchanged.
`cancel_ok_passes_a_paused_publish_and_survives_retirement` checks readiness,
retry and retirement before the first pop.

The TCP tests in `connection_retry` wait for FlowOk(false) and exercise
the following paths without a resume.

- `peer_close_retires_paused_publish_and_receives_close_ok` checks the peer
  error on both receipts and the required CloseOk.
- `local_close_retires_paused_publish_and_keeps_sibling_writable` checks
  Close, a crossing Flow, CloseOk, both receipts and a sibling publish.
- `locally_closed_paused_channel_number_can_publish_again` reopens the
  only channel number and verifies the new body on the wire.
- `paused_publish_racing_peer_close_cannot_precede_close_ok` resumes the
  publisher after retirement and holds CloseOk on the I/O thread until
  admission returns. The rejected confirm arms that thread alone.

`frames::tests::paused_close_keeps_content_only_for_a_started_publish`
checks the boundary between queued and started content.

The fork writes a protocol rejection before applying its verdict.
Upstream 4.13.0 exempts only Flow and FlowOk from deferral. A rejected
publisher acknowledgement on a blocked channel would therefore spend the
write allowance without sending Close. Let Channel.Close through the same
gate while queued writes retain the pending verdict. Keep the existing
deadline and shutdown handling. In `connection_retry`,
`paused_publish_allows_the_rejection_close_write` checks the 406 Close
and both failed receipts without resuming flow.

Upstream has no supplied-driver stop. For the fork's stop, keep the
ConnectionAborted error and mark just the synthetic fallback. Boundless
`src/protocols/amqp/mod.rs` uses `Error::is_driver_stop` to distinguish a
deferred write retired by Disconnect from an independent socket failure.
`a_supplied_driver_stop_releases_waiters_without_an_observed_failure`
checks the distinction on the pending write. An already selected cause
still wins.

### Reapplying the existing patches

- Use the release's enqueue ordering for both Publish entries and its
  confirmation barrier. The split entry still attaches the confirmation
  sink before enqueue. Frame admission still precedes deferral. The
  `frames` tests exercise both channels and the same-channel transaction
  barrier. `split_publish_observes_the_last_write_even_before_dispatch_returns`
  checks shutdown with a deferred receipt.
- Take upstream QoS recovery. It replaces the earlier removal of local QoS
  replay. `basic_qos_is_recorded_for_recovery` checks both scopes. Boundless
  uses a supplied stream and does not enable automatic recovery.
- Keep the frame ceiling and typed failures described above. Boundless
  `src/protocols/amqp/mod.rs` supplies the proposal. Upstream defaults to
  a 16 MiB limit. Its large-handshake tests request that size explicitly
  and check the fork's exact inbound and outbound limit errors. The memory
  limit tests also exercise omitted, low and negotiated proposals.
- Keep upstream URI timeouts, dial cancellation and close during reconnect.
  Boundless `src/protocols/amqp/completion.rs` uses the supplied driver.
  Its explicit stop already settles pending work with ConnectionAborted.
  A cancelled dial during this stop must let join finish successfully.
  The immediate-stop and pre-poll stop tests in `supplied_driver` check
  handshake failure, join and transport release.

### Lint cleanup

Box the optional consumer in the receive state used for AMQP deliveries
so Get and Return do not carry space for a Consumer. The same consumer
still receives the header and body. Mark DispatchKey::same as must-use
for the receipt comparisons in the AMQP adapter. The delivery sequence
and dispatch tests cover both paths.

### Report serialization failures during measurement (#2119)

The fork's counting writer maps generator errors to the maximum u64.
A field value without a wire tag then appears to exceed the frame limit.
Propagate serialization failure through measurement and admission before
queuing frames. Boundless `src/protocols/amqp/completion.rs` relies on
actual measured sizes. Exercise native admission with an unencodable
table and check that no frame or confirmation is registered.

### Expose live consumer membership (#2511)

Boundless can finish a Reply before cancellation completes or drain one
after deregistration. A second Consume with the same active tag can cost
the connection. Expose a read-only query on the channel's existing
registry for `src/protocols/amqp/completion.rs`. Keep admission policy in
Boundless. Check that the duplicate sends nothing, the original consumer
still receives deliveries and the tag can be reused after retirement.

### Identify the channel in flow events (#2519)

Upstream applies Flow per channel but emits only the active bit.
A queued pause and resume on different channels are indistinguishable
to a Program. Carry the issued channel key supplied at creation through
event enqueue. Boundless `src/protocols/amqp/{mod,output,program}.rs`
exposes it on Flow and the Channel and TxChannel grants. Read events
after wire-number reuse and match each to its original grant. Preserve
connection-wide Blocked and Unblocked events.

### Reject methods during incomplete content (#2507)

Upstream dispatches Ack while Basic.Return A still awaits its header or
body. A resolves without a return. When A's content finishes, the next
publication B can receive A's message. Boundless `src/protocols/amqp/publish.rs`
retains the pair that lapin supplies. This misdelivery qualifies for the
approved fork repair.

Check the channel's receive state before dispatching a method. Use the
existing Connection.Close(505) write and shutdown path for incomplete
content. Exercise Ack and Nack before the header and mid-body. Neither
publication may receive a false result. A sibling RPC can finish during
legal content assembly, but the connection exception ends both channels.
Check the routed control channel too. Two consecutive Return methods
there must stop a following Blocked event. Validate a Close inside its
receiver to retain the rejected method and its observer context. Boundless
checks the rejected Connection.Close on a channel awaiting a header.
A Channel.Close interrupting content on zero has no application channel
observer. Use the connection observer for that rejection so Boundless
keeps the peer method and reports the violation. Its scripted peer checks
both Close methods on zero. The routing tests check the 505 write for
a partial Get interrupted by Channel.Close and for Connection.Close
interrupting content on zero. The former fails the Get and sibling QoS
with the rejected envelope. A pending Get without content and a
Connection.Close on zero during content on another channel remain legal.

### Protect active consumer registrations (#2517)

Upstream accepts ConsumeOk(a) for a request naming b and replaces the
registration for a. The fork also retires the displaced consumer.
Deliver(a) then goes to b's Reply in Boundless `src/protocols/amqp/pump.rs`.
This misdelivery qualifies for the approved fork repair.

Keep the requested tag in the pending Consume. Require an explicit tag
to match and insert only into a vacant registry entry under the lock.
Recovery may reuse an occupied entry only for the same consumer object.
The upstream recovery test checks delivery to that original consumer.
Fail the pending Consume once through the protocol rejection path.
Mark a tag mismatch as a method violation so Boundless can distinguish
the rejected argument from an interrupted frame sequence.
Exercise a mismatched unused tag, a live tag and a generated tag colliding
with a live one. Check that no delivery reaches the wrong Reply.

### Correlate a complete return with its publication (#2522)

Upstream settles a multiple Ack in tag order. Each resolver takes the
next completed return. With routed plain A and mandatory unroutable B
outstanding, a complete Return B followed by multiple Ack(2) gives A
B's content and gives B a bare Ack. Both frames are legal. This separate
misdelivery qualifies for the approved fork repair.

For ordinary and split publication, mark the one pending mandatory or immediate tag
at registration. Attach its return to that entry through single and
multiple confirmations. Boundless `src/protocols/amqp/mod.rs` checks
availability before collecting another such Body. Settlement, failed
admission or channel teardown releases the slot. Caller departure and
Delivery disposal leave pending attribution intact. Keep plain
publishes concurrent and unconfirmed returns available to the aggregate
drain. Exercise both early Deliveries through `publish.rs`, including
replay of B's body, a separate Ack for A, and reuse after settlement.

Both APIs share the channel's confirmation sequence. A second eligible
publish through either would leave no way to choose between the two
tags. Return WouldBlock before writing it. The ordinary publish test
checks that the first tag still receives its return. A Return without
an eligible tag could otherwise reach a later publish, and a second
complete Return would overwrite the first. Reject both as method
violations and check the Connection.Close(505) write in
`unsolicited_and_duplicate_returns_reject_the_method`.

## Report the heartbeat receive threshold

Upstream 4.13.0 checks for silence strictly longer than four half-intervals,
clears the timer, trips the kill switch and queues a unit
`MissingHeartbeatError`. Keep that order, the fork's read pause and restart,
and the same error text and recovery policy. Carry the duration used in the
comparison on the queued error. Boundless's `src/protocols/amqp/mod.rs`
(`Native::lapin`) needs that limit to classify keepalive expiry even when
the handshake result has yet to reach its task. The proposal can differ
from the negotiated interval.

The heartbeat regression
`a_paused_read_skips_the_missing_heartbeat_check_and_restarts_it_at_resume`
checks the error queued after resume against the threshold, with silence
longer than the limit. Reassess when upstream exposes the firing threshold
on this error.

## Rebuild on amqp-rs/lapin v4.13.1 (b26ca483)

Retain upstream broker-close filtering and poison reset (#3215, #3217)
inside the supplied transport shutdown guard. A Close interrupting unfinished
content still fails sequencing. Test complete deliveries behind Close,
crossed Close and reuse during Open in channel_close_deliveries. Preserve
the fork's close evidence, dispatch guards and explicit confirmation
routing, which already restricts returns to eligible publications.
Keep upstream recovery of buffered writes with the original close evidence.
The existing fork lock selects the controlled codec and runtime.

For #3216 use the upstream 16 MiB floor for inbound content headers only.
RabbitMQ relays headers indivisibly and can grow them on redelivery.
Use the same prefix decision for growth, readiness and refusal. Keep the
typed FrameTooLarge sizes and Close(501) instead of upstream's generic
protocol error. content_header_frame_max checks growth, the guard and
the unchanged body ceiling. Other frame and outbound limits are unchanged.

## Relayed message bytes (Boundless #3457)

Follow the codec revision preserving publisher short strings. Registry and
consumer maps now look up ShortString keys directly because the diagnostic
text view of a binary field cannot serve as key identity. Keep the public
has_consumer string lookup and refuse oversized names before conversion.
Exercise registration, cancellation, topology removal and content header
lookups in the unit and content_header_frame_max suites. Boundless checks
the original bytes on delivery, Get and return replay with a controlled peer.

## Explanations keep their bytes (Boundless #3872)

Follow the codec revision that preserves the reply text of both Close methods
and the Connection.Blocked reason. RemoteClose already carries the whole Close.
Event::ConnectionBlocked now carries the ShortString instead of a String, whose
conversion would keep only the diagnostic view of bytes that are not UTF-8.
Upstream refuses these methods as malformed and ends the connection. With this
patch they take the ordinary Close and Blocked paths, unchanged. Boundless
drives a channel refusal beside a working sibling, a connection refusal and a
Blocked notice with such bytes.

## Bound multiple publisher confirms (#2506)

Inherited from 4.13.1 (b26ca483). A multiple Basic.Ack or Basic.Nack
beyond the last issued tag could settle every pending publication with
a result the broker did not establish. Check the upper bound under the
pending lock before removing any entry. Keep the existing 406 rejection
path for bad confirms, the zero all-pending path and valid ranges whose
upper tag was already settled. Reuse the range check from c38cffd.

Regression in multiple_ack_or_nack_beyond_the_last_published_tag_is_refused
covers both decisions, empty and nonempty queues, valid bounds and all-pending.
Not reported upstream by the owner's decision. Recheck with each Lapin
update and retire the check once upstream enforces the bound.

## Test the pending heartbeat during the blocked interval (Boundless #1861)

The fork's one-pending-heartbeat regression counted all wire heartbeats
up to Basic.Qos, including valid later intervals. Count admissions while
blocked after three skips, require the queued heartbeat on the wire and
still require another after Qos. This test-only correction covers the
AMQP 0-9-1 driver under broker backpressure. No production change.
Remove with the pending-heartbeat patch. Not reported upstream by
the owner's decision.

## Account for the racing Connected event in receive-pause tests (Boundless #2333)

OpenOk resolves the connection before dispatching Connected. A listener
installed on another worker may receive that event. All three held-event
tests allow it once at the head and still check each of the 70 Unblocked
frames and the channel reply. The AMQP 0-9-1 receive backpressure tests
are fork additions. No production change. Reassess with event dispatch
changes. Not reported upstream by the owner's decision.

## Delimited malformed frames (Boundless #2520, #2514)

Upstream stops I/O on parse failure. After writing Open, a complete
heartbeat with payload or malformed content header now uses the same
guarded refusal as oversized input (501 or 505 respectively). Stop reading
the offending bytes, keep the failure while writing Close and retain the
old silent stop before Open, on bad delimiters and for other parsing errors.
Boundless needs the frame refusal for Get, consumers and returned messages
and the peer needs the connection exception. Tested on both sides of Open
by parsed_rejections_answer_only_after_open_is_written. Inherited, unreported
by owner decision. Recheck each release and retire when both failures are
answered without delivering malformed properties.

## Check method routes before dispatch (Boundless #2518, #2644, #2645)

Upstream dispatches channel methods on zero and lets channel lookup and
receiver availability choose the error for connection methods elsewhere.
Boundless must never answer a Flow on zero or lose a connection exception
to a missing or retired channel. Reject channel methods and bodies on zero
with 504 and connection methods elsewhere with 503. Keep the original
Close facts and observer before rejection, ignore late traffic belonging to
retired channels as before and retain the guarded Close write. Covered by
wrong_method_routes_and_control_body_are_connection_exceptions and
remote_close_tests (including pending calls and synthetic partial content).
Inherited, unreported by owner decision. Check each release for equivalent
routing, error codes and Close retention before retiring.

## Cancel acknowledgement before consumer tag reuse (Boundless #2521)

Upstream deregisters first and skips every nowait acknowledgement.
RabbitMQ retains the tag after a timeout and can reject the replacement
subscription, closing the connection. Read the boolean server capability
accept_consumer_cancel_ok on each Start. Preserve silence on nowait without
it. Reserve a counted peer reply and queue CancelOk before retirement wakes
Boundless consumers, including ordinary cancellations. Write failure and
the peer reply limit still end the connection through InternalRPC.
Covered by cancellation_acknowledgement_precedes_tag_reuse_when_negotiated,
the blocked reply drain and 257th reply tests. Inherited omission, with an
ordering risk in the fork's deferred reply path. Unreported by owner
decision. Reassess each release for capability and ordering support.

## No TuneOk above an offered maximum (Boundless #2513)

Upstream raises a nonzero offer below the minimum to 4096 before sending
TuneOk. A Boundless connect must refuse that impossible negotiation. End
the handshake through the step resolver and I/O error path before Open
with no further writes and keep the three negotiated inputs for the caller.
Valid offers, including zero, keep the existing completion path. Covered by
subminimum_tune_stops_before_tune_ok and the negotiation tests. Inherited,
unreported by owner decision. Recheck each release for equivalent validation
and preservation of the rejected offer.

## Preserve rejected frame facts

The refusal patches above attach the rejected Tune, wrong method route,
heartbeat or body envelope, or fixed malformed header prefix to the same
error that ends the operation. Boundless uses these in its peer responses.
Never copy an arbitrary payload or authentication method arguments.
The negotiation, parsed refusal and wrong route tests above check the
retained facts. This is fork integration. Retire with equivalent upstream
errors. No upstream report by owner decision.

## Supplied entry points (Boundless #3665)

Boundless and its executor and handshake tests use
`from_connector_completion`. Remove both supplied stream constructors,
their private setup and the connector future wrapper. The tests in
`supplied_driver` and `connection_close` now provide single-use connectors
with the default zero retries. Completion admission is eager. Test stop
during a pending connect before any write, alongside the immediate stop
and blocked header cases. The connector supports declared recovery, so
the old stream-only ban on recovery is gone. Check the actual connector
restrictions on implicit authentication and token refresh before I/O.
The oversize close fixture uses the connector setup before handshake
admission to retain its parser counters. This retires fork-only entries
without changing upstream paths.

For a misrouted Close, pass the route to the observer before selecting
the terminal error. Its one shared projection can retain both the original
Close and the wire route. Existing observers keep their rejection callback.
Covered by connection_close_context_precedes_rejection_effects in the fork
and Server. Part of the same fork integration and retirement condition.

Before Open the rejected frame has no Close write. Resolve any live
handshake with the same reserved error even between frame steps, before
task cancellation can substitute ConnectionAborted. The supplied_driver
test close_during_async_authentication_retains_peer_facts checks both
waiters, the route and the Close, alongside the unrelated channel case.

## Queue channel replies during dispatch (Boundless #3707)

Upstream 4.13.1 starts channel shutdown and spawns a future that both
queues Channel.CloseOk and waits for its write. It similarly defers
FlowOk. The inherited scheduling window matters to Boundless because
the Close observer can already have returned a refused Recover to its
caller. A following disconnect can reach the wire first, even though the
broker is still owed the channel acknowledgement.

Keep the observer before the channel transition. During dispatch, reserve
the existing peer-reply count, call the generated completion entry to
enqueue the acknowledgement, and let the worker await the write. The
local Connection.Close command follows SetConnectionClosing, which has
to take the same shutdown guard as dispatch. No wait for socket progress
is made under that guard. Queue FlowOk before reporting Flow. CancelOk
already used immediate admission and keeps its capability and tag rules.
The helper now accepts only a completion result, so none of the three
handlers can defer admission to the worker.

Keep paused-publish retirement, the channel poison, removal and optional
error event. The CloseOk send hook now runs in dispatch after enqueue,
before returning to the parser. A write or admission error still reaches
the existing connection error path. The 257th outstanding reply still
selects the limit before admission. Task cancellation still releases
the count. No change to deadlines, recovery, connection-level CloseOk
or the separate protocol rejection writer.

Coverage in connection::remote_close_tests checks queue order and counts
before the worker runs, and a failed acknowledgement write. Also run
memory_limit_tests, channel_close_deliveries, connection_retry and
remote_close_observer. Boundless amqp091::tests::ownership::loss::
disconnect_after_recover_refusal_cannot_overtake_channel_close_ok holds
the observer across native disconnect submission and checks both exchanges
on the wire. Unreported by owner decision. Reassess at each release and
retire when upstream orders both replies before subsequent local close.

## Hand each return over at once (Boundless #2896, #3869)

Upstream keeps a complete return in the channel: with confirms until the
confirmation takes it, otherwise until wait_for_confirms drains it. The fork
charges it to the connection's receive limits meanwhile. Returns that nobody
collects then stop the reader, and returns on several channels can hold up the
confirmations behind them.

`Channel::observe_confirmed_return` gives the next returnable publish an
observer. It takes the message once the content is complete, outside the
channel's status and return locks, and the confirmation then carries none.
Dropping the message returns its part of the limits. The confirmation, a
channel failure or a replacement drops an unused observer. One returnable
publish at a time stays the caller's rule, so the observer cannot meet another
publish's return. Without an observer the confirmation carries the message as
upstream does.

`Channel::report_returns_as_events` reports every other return of that channel,
transactional ones included, as `Event::Returned`, in order with the
connection's other events and with the channel's key. It keeps its part of the
limits until it is dropped, and a full event queue holds it like any ordinary
event. `Event` is no longer `Clone`. Upstream collection stays the default.

Covered by single_and_batch_confirms_keep_returns_with_the_eligible_tag,
returns_are_events_in_order_and_hold_the_limit_until_dropped and
returns_with_a_confirmation_due_do_not_hold_up_the_confirmations. Unreported.
Reassess when upstream hands returns to a callback or bounds what it keeps.

## Keep the supplied driver on early handshake failure (Boundless #4090)

Upstream v4.13.1 starts I/O before setting the connection to Connecting.
Its async connector reports a failure directly and has no caller-owned
driver. The supplied connector in this fork also started I/O first, then
dropped the only join handle when the state check failed. Drop requests a
stop. It cannot wait for thread exit or report a panic.

Once the thread starts, Connection::from_connector_completion returns the
driver with a failed handshake even if admission fails synchronously.
A failed dial leaves its cause in the connection before teardown can record
a stop. A failed transport has its selected I/O error. Keep those causes
when a state refusal would hide them. Authentication preflight and thread
creation failures remain constructor errors.

After Connecting but before ProtocolHeader is queued, the frame queue
cannot find the handshake. Upstream v4.13.1 clears the queued steps on
dial failure. In this fork the I/O loop's stop on exit could then replace
the dial error with a synthetic abort. Both connector entry points now
reject the registered handshake with the final dial error before clearing
those steps. Both paths reach the same one-shot resolver. Earlier attempts
still retry and an explicit driver stop still bypasses dial failure.
Cancellation, deadlines and close policy are unchanged.

Boundless amqp091::State::open installs State::cleanup with its reserved
join permit before consuming the completion. The connection test
early_failure_keeps_the_driver_joinable holds thread exit before the state
check for both EOF and connection refusal. The handshake and join must
both report the original I/O failure. Boundless also exercises a peer
closing after the header and joins an I/O panic with an outstanding child.

The connection test dial_failure_between_connecting_and_header_keeps_its_cause
lets the I/O thread exit in this gap before submitting the header.
It checks the refusal on both the handshake and join, and checks that
stopping during the same dial gives a driver stop and a successful join.
