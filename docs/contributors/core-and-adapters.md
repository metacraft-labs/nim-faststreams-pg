# The core and its adapters

The library runs on more than one event loop, and without one:
`std/asyncdispatch`, chronos and blocking code today, and the event loop of
nginx worker processes later. Each has its own futures, timers and way of
watching a socket, so the library is split in two:

- **the core** (`src/faststreams_pg/core/`) holds every rule of the library
  and never waits. It holds no future, no timer and no global state;
- **an adapter** (`src/faststreams_pg/asyncdispatch.nim`,
  `src/faststreams_pg/chronos.nim`, `src/faststreams_pg/blocking.nim`)
  drives the core with one loop's means.
  It owns the futures its callers await, waits for what the core asks for,
  and calls the core again. The blocking facade is the adapter without a
  loop: it waits in `poll(2)` on the calling thread, and its procedures
  return their values instead of futures.

An application imports one adapter module, which re-exports the core's
public types and loop-free procedures (`core/surface.nim`) beside its own
procedures that wait. The rest of the core is its interface to adapters,
which an application never calls.

## The core's modules

| Module                     | Holds                                                                                                         |
| -------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `core/types.nim`           | Profiles, statements, parameters, batch items and outcomes, owned results, borrowed rows.                     |
| `core/ownership.nim`       | The thread and process an object belongs to, and the check that refuses its use elsewhere.                    |
| `core/connection.nim`      | `PgConnection`; opening one on the loop or on a helper thread; closing; notifications.                        |
| `core/batch.nim`           | The batch state machine: queueing, flushing, reading results, the record of prepared names.                   |
| `core/cancel.nim`          | Cancelling a batch on the server and reading the rest of it before its connection is reused; the `Canceller`. |
| `core/procedures.nim`      | Procedures: what takes several connections and batches in a row, written once (below).                        |
| `core/rotating_target.nim` | Credential re-resolution, as a procedure.                                                                     |
| `core/selftest.nim`        | A pool's self-test, as a procedure; it also resolves the catalog's parameter type names.                      |
| `core/prepare_script.nim`  | Reading a file of `PREPARE` statements into declarations, and making them statements.                         |
| `core/pool.nim`            | `PgPool`: its bookkeeping, the decisions of acquire and release, its handshake and refill.                    |
| `core/verified_tls.nim`    | The verified-TLS policy for connection strings.                                                               |
| `core/surface.nim`         | The public interface every adapter re-exports.                                                                |

## The contract: needs

Every core operation that would have to wait returns a `Need`
(`core/connection.nim`) instead:

- `wait`: `waitRead` (the socket readable), `waitWrite` (writable),
  `waitReadWrite` (either, for a flush, which must also read what the server
  sends meanwhile), or `waitNone` (the operation has finished);
- `fd`: the socket to wait on. It can change while a connection opens, so an
  adapter takes it from every need rather than once;
- `deadline`: when time bounds the operation, the monotonic instant by which
  the adapter must call the core again, ready or not.

The adapter waits for the need, then calls the core again, saying what
happened. The core's state machines are:

| Machine                                | Started by              | Advanced by                                      | Ends with                                                |
| -------------------------------------- | ----------------------- | ------------------------------------------------ | -------------------------------------------------------- |
| A handshake on the loop (`OnLoopOpen`) | `startOnLoop`           | `resume` when ready; `timedOut` at the deadline  | `waitNone`: open, in non-blocking pipeline mode, on `fd` |
| A batch (`BatchRun`)                   | `beginBatch`            | `step(readable)`                                 | `waitNone`; then `outcomes`                              |
| A wait for notifications               | `beginNotificationWait` | `consume` when readable; nothing at the deadline | the handlers have run                                    |

Which of the two handshakes opens a connection is the core's decision
(`opensOffLoop`): off the loop when the caller asks, and always for a target
that names a host without `hostaddr`, whose name libpq would look up
synchronously (`resolvesHostName`).

Their states:

- **A handshake on the loop** follows libpq's polling status: it waits for the
  socket to become writable (`PQconnectStart`'s first status), then calls
  `PQconnectPoll` each time the socket it waits on is ready, until libpq
  reports the connection made or failed. At the deadline, `timedOut` closes
  the connection and returns the error to raise; `abandon` closes it when
  the adapter stops waiting for a reason of its own.
- **A handshake off the loop** (`OffLoopOpen`) is prepared (libpq checked
  to be thread-safe, its connection string bounded by libpq's
  `connect_timeout`, its channel created), then
  started on a helper thread with a `WakeProc` that wakes the adapter's loop
  once the result is in the channel. The adapter waits for that until the
  handshake's `deadline`. It then `receive`s the result, and either `adopt`s
  the connection, or, if it stopped waiting first (`timedOut`), closes the
  late connection when it arrives (`closeLate`). When the result and the
  deadline reach the loop in the same turn, the deadline wins, and
  `timedOut` closes the connection the adapter has taken already. Either
  way it joins the thread once the thread has ended, without blocking its
  loop.
- **A batch** marks its connection busy, queues its commands and a Sync, and
  then moves through three phases: flushing (it needs `waitReadWrite` until
  `PQflush` is done), reading each command's results in order (`waitRead`
  whenever libpq is busy), and reading the Sync's result. Then it brings the
  connection's record of prepared statements in line with what the server
  ran, frees the connection, and has its outcomes. `step(readable)` is told
  whether the socket became readable since the last step, and reads that
  input first. Row callbacks and notification handlers run inside `step`.
  A batch may have a deadline, which every need it returns carries; at the
  deadline the adapter calls `timedOut`, and then `abandon`. A batch its
  caller abandons is cancelled on the server and read to its end before
  its connection is used again (`abandon`, which starts a drain; see
  [Deadlines, cancellation and the drain](#deadlines-cancellation-and-the-drain)).
  An adapter that can no longer wait for the socket at all calls `abort`
  instead, which closes the connection.
- **A connection** is open, and busy while a batch or a notification wait
  uses it; draining while the library reads the rest of an abandoned batch;
  broken once it failed (it is not used again); retired when its holder may
  finish with it but its pool must close it on release; and closed.

When the core closes a connection, it first calls `unbind` on the adapter's
`ConnBinding` (the adapter's hold on the socket), so the adapter can take
the socket off its loop before libpq closes it. libpq also closes the
socket by itself: when the server drops the connection, and while a
connection opens, when it moves on to another address and opens another
socket in its place. The operating system gives the closed socket's number
to the next descriptor the process opens, and an event loop asked to
register a number it still holds fails an assertion, which ends the
process. So wherever the core gives control back to the adapter or runs
the caller's code, it checks that libpq still has the socket it last named
to the adapter, and that the connection has not failed (`followSocket`);
if not, it calls `unbind` there and then. From then on the connection
names no socket: an operation that would wait on it raises
`PgConnectionError` (08006, `waitOn`) instead. An adapter keeps nothing
armed on the socket while it calls the core, because an event loop can
take a closed descriptor off its records only while nothing is armed on
it: the chronos adapter removes what each wait armed when the wait ends,
and the std/asyncdispatch adapter, which cannot remove a single callback,
registers the socket again before such a call when a wait left one armed
(`disarm`).

## The contract: ownership

A connection and a pool belong to the thread and the process that created
them (`core/ownership.nim`): the socket is registered with that thread's
loop, libpq's state is used without locks, and a process forked from it
shares its sockets. They also belong to the adapter whose module created
them: their socket, their timers and their waiting callers are that
adapter's. Each records its owner when it is created, and its binding
(`ConnBinding`, `PoolBinding`) records its adapter's name (`adapter`). An
adapter calls `checkUse` with its own name first in each of its operations,
before it reaches libpq or its loop: it checks the owner (`checkOwner`) and
the adapter (`checkAdapter`). The core's own operations that touch libpq
(`close`, `transactionStatus`, `backendPid` and a pool's `close`) check the
owner too, and so does a pool's `withhold`, which does not touch libpq but
changes what the pool serves. Being the same procedures through every
adapter's module, they serve any adapter's connections and pools. Anywhere
else they raise `PgUsageError`.

## The contract: procedures

Some of the library's work takes several connections and batches in a row:
following a rotated credential, a pool's self-test, a pool's handshake and
its refill. Each is written once, in the core, as a procedure: a closure
iterator that yields a `Step` (`core/procedures.nim`) whenever it would
wait:

- `stepConnect`: open a connection (the adapter's own `connectPg`);
- `stepBatch`: run a batch on a connection (the adapter's `runBatch`);
- `stepSleep`: wait some milliseconds (a pool's refill after a failure);
- `stepHook`: run the pool's on-connect hook on a connection just opened.
  The hook is the adapter's own (its futures, or none in the blocking
  facade), so the core carries it as an opaque `RootRef` that only the
  adapter that made it can run. A rotating target yields this step after
  every connection it makes, so the self-test's connections run the hook
  as the pool's do (`core/rotating_target.nim`, `connectProcedure`).

The adapter performs the step, records the answer in the procedure's
`StepContext` (the connection, the outcomes, or the error the step failed
with), and resumes the procedure. The procedure reads the answer, and an
error is raised right there, inside the procedure, where its own `try`
statements handle it. A procedure that opens a connection for its caller
leaves it in the context. Procedures nest: one runs another by yielding its
steps.

A procedure must be driven to its end: one dropped where it waits never
runs its `finally` blocks, so its counts and its connections would be left
behind. An adapter whose caller can stop waiting in the middle (chronos,
where a future can be cancelled) unwinds it instead: it answers the step
that was waiting with the cancellation (`answerCancellation`), which the
procedure raises where it reads the answer, and answers every later step
the same way without performing it, until the procedure has ended. A
procedure therefore reads the answer of every step, a sleep's included
(`slept`), and one that would retry a failed step, as a pool's refill
does, asks `cancelled` first and ends instead: each retry would fail at
once with the same cancellation, which the adapter answers without
waiting, forever.

## The contract: pools

A pool's decisions are the core's; what waits is the adapter's:

- `beginAcquire` raises when the pool refuses to serve, and otherwise says
  how to serve the caller: an idle connection, a new one to open (already
  counted, with `openFailed` when it cannot be opened), or a wait until the
  decision's `deadline`. A waiting caller is a `PoolWaiter` the adapter
  queues (`wait`). The core hands it a connection (`handTo`), which wakes it
  through the adapter's `deliver`; and when the adapter ends the wait,
  whatever woke it (a hand-over, its timeout, its caller's cancellation),
  `endWait` returns the connection handed over, which the caller then
  holds, or nil, and no connection reaches the caller afterwards. A
  hand-over and a timeout in the same turn of the loop thus decide one
  outcome.
- `beginRelease` closes the connection when it cannot be reused, hands a
  reusable one out or keeps it, and says whether to schedule the refill or
  to open a connection for a waiting caller.
- The refill: `requestRefill` says whether to schedule it; on the loop,
  later, `refillDue` says whether to run `refillProcedure` now. The
  blocking facade, which has no loop to run it later, runs it when the
  program calls `refill`, and returns from it while the refill waits after
  a failed replacement.
- `start` runs the self-test procedure, then `finishStart` records its
  verdict.

## Deadlines, cancellation and the drain

A caller bounds a batch with a deadline (`Deadline`, an absolute instant on
the monotonic clock, or none). When the deadline passes, the batch may still
be running on the server, and nothing the server sends for it may reach the
connection's next batch. So the library cancels it on the server and reads
the rest of it before the connection is used again (the drain), or closes
the connection.

A caller also abandons a batch by triggering the `Canceller` it gave it, or
by releasing its connection while the batch is in flight; on chronos,
cancelling the batch's future abandons it too. Each takes the batch to the
same drain. The batch's caller does not wait for any of that: at the
deadline its batch fails with `PgDeadlineExceeded`, after a `Canceller` or a
release with `PgCancelled`, and a cancelled chronos future ends as
cancelled. The drain goes on without the caller, under
the adapter: on an event loop as a task of its own, which ends at the latest
when the grace period does (below); in the blocking facade inside the call,
which therefore returns at the latest at its deadline plus the grace
period.

### A connection's states

| State     | What the core records                               | Used by                                       |
| --------- | --------------------------------------------------- | --------------------------------------------- |
| idle      | in its pool's list of idle connections              | the next `acquire`                            |
| lent      | held by a caller, `busy` false                      | its holder                                    |
| in flight | `busy`: a batch (`BatchRun`) or a notification wait | that operation alone                          |
| draining  | `busy` and `draining`: an abandoned batch (`Drain`) | the drain alone; a new operation waits it out |
| closed    | `broken`, and the libpq connection finished         | nobody                                        |

A connection that drains is out of its pool: a release that finds it
draining, or in flight (which the release abandons first), is finished only
once the drain has ended, by the adapter, which then gives the connection
to the pool's usual release (`beginRelease`). The
pool still counts it open meanwhile, so an on-demand pool does not open one
more in its place.

### The drain (`Drain`, core/cancel.nim)

`abandon` on a batch that has not ended turns it into a drain, and returns
it; on a batch that has ended it returns nil, and there is nothing to do.
The drain marks the connection draining, counts it in its pool's
`draining`, sends the cancel (below), and from then on reads the batch in
drain mode: what the server sends is read and discarded, no row callback
and no notification handler runs (the caller has gone), and notifications
stay in libpq's queue for the connection's next batch or wait. The batch
still keeps the connection's record of prepared statements exact, since a
Parse of the batch may have run before the cancel. The drain counts what
it read and the first error among it (`DrainRecord`, which a connection
keeps for its last drain: after an effective cancel, 57014).

The connection is used again only when both of these have happened, in
either order:

1. the cancel request completed: libpq reported it complete
   (`PQcancelPoll` returning `PGRES_POLLING_OK`), which it does only once
   the server has closed the cancel connection, the server's way of saying
   it has acted on the request; no cancel of this connection can then still
   be on its way to the server, which discards a cancel that finds the
   backend waiting for a command;
2. every result of the batch has been read, up to and including its Sync.

If both have not happened by the end of the cancel grace period, counted
from when the batch was abandoned (`cancelGraceMs`, 2 s unless the pool or
`connectPg` is given another), the connection is closed and counted in
`closedAfterCancel`. So is a connection whose cancel cannot be sent or
fails, and one that fails while it drains. A batch that has read every
statement's results and waits only for its Sync's sends no cancel: the
server has nothing left to stop, and the drain only reads the Sync's
result, within the same grace period.

### The cancel

A cancel goes over a cancel connection of its own (`PQcancelCreate`),
which keeps the connection's `sslmode` and `gssencmode`, so a cancel to a
server reached over TLS is sent over TLS
([libpq-cancel](https://www.postgresql.org/docs/17/libpq-cancel.html)). The
library never calls `PQcancel` or `PQrequestCancel`, which block and never
encrypt. A cancel is sent in one of two ways:

- **on the loop**: `PQcancelStart`, then a `PQcancelPoll` each time the
  cancel connection's socket is ready, as a handshake on the loop does
  (libpq applies no `connect_timeout` to it: the grace period bounds it).
  The socket can change between two polls, so the adapter takes it from
  every need, registers it for that wait only, and takes it off its loop
  before it calls the core again;
- **off the loop**, for a connection whose handshake ran on a helper thread
  (`openedOffLoop`), for the reason its handshake did (the CPU work of TLS
  stays off the loop): a helper thread runs `PQcancelBlocking`, which libpq
  bounds with the connection's own `connect_timeout`, and hands its result
  back as an off-loop handshake does (`OffLoopCancel`). The cancel
  connection is created on the loop's thread, which owns the connection it
  copies. A drain that ends before the result arrives leaves the thread to
  finish; the cancel connection is freed when the result arrives
  (`finishLate`), and the thread joined once it has ended. The blocking
  facade, which has no loop to keep free, does the same, so that its pools
  behave as on every adapter.

### The adapter's contract for a drain

A drain is driven like the other machines, except that it waits on two
things at once: the connection's socket for the batch, and the cancel (its
socket on the loop, or the helper thread's wake-up off it). Each call
returns `DrainNeeds`: the batch's need, the on-loop cancel's need
(`waitNone` when there is nothing to wait for), and the end of the grace
period.

| Call                   | When                                                       |
| ---------------------- | ---------------------------------------------------------- |
| `begin`                | first, with nothing armed on the connection's socket       |
| `batchReady(readable)` | the connection's socket is ready                           |
| `cancelReady`          | the cancel connection's socket is ready                    |
| `offLoopCancel`        | after `begin`: the cancel to send from a helper thread     |
| `startCancelThread`    | starts that thread, with the adapter's `WakeProc`          |
| `cancelArrived`        | the thread's result has been taken (`receive`)             |
| `expire`               | the grace period has ended first                           |
| `fail(why)`            | the adapter cannot wait any more (its loop refused a call) |

The drain has `ended` once it kept the connection (`kept`) or closed it.
The adapter then completes a release that waited for it, and lets an
operation that waits for the drain go on: a batch or a wait for
notifications started on a draining connection waits until the drain has
ended, within its own deadline, and then runs, or fails because the drain
closed the connection; a batch whose `Canceller` is triggered meanwhile
stops waiting and fails at once (below). (In the blocking facade a
connection never drains outside a call, so nothing waits for a drain
there.)

At the deadline the adapter's wait for the batch ends (every need of the
batch carries the deadline); it calls `timedOut`, which counts the deadline
in `deadlinesExpired` and returns the `PgDeadlineExceeded` to raise, then
`abandon`, and drives the drain it returns. When a chronos future is
cancelled, the adapter calls `abandon` where its wait was cancelled, and
the future ends as cancelled.

### Who abandons a batch, and when

The adapter keeps the batch in flight on its connection's binding, so that
each of the other ways a caller abandons it reaches it:

- **a `Canceller`**: the adapter has it wake a `CancelListener` of its own
  while the batch is in flight (`listen`, `unlisten`); `cancel` wakes it
  (`wake`), and the batch fails with `PgCancelled`. A `Canceller` triggered
  before the batch starts fails it at once, nothing sent, also one
  triggered while the batch waits for an earlier batch's drain: the adapter
  waits for the drain with a listener of its own on the canceller, so the
  wait ends as soon as the canceller is triggered, while the drain goes
  on; it looks at the canceller again right before the batch starts, and
  `listen` wakes at once a listener of a canceller triggered already. It
  belongs to the thread that created it: `cancel` raises `PgUsageError` on
  another thread, and `runBatch` refuses a batch given another thread's
  canceller with `PgUsageError`, before anything is sent (`checkOwner`),
  since that thread's `cancel` would otherwise complete the batch's future
  outside the batch's own loop;
- **a release**: `release` of a connection whose batch is in flight asks
  for that batch to be abandoned, with `PgCancelled`, and is finished once
  the drain has ended.

Either can be triggered while the batch's own `step` runs, from a row
callback, so neither abandons the batch there and then: each only asks for
it, and the adapter abandons the batch after the step returns, or as soon
as its wait is woken. The core's `step` and `abandon` therefore never run
inside each other. The adapter records the request on the connection
(`askAbandon`), and the step that runs that code calls no row callback and
no notification handler again, for the rows and notifications libpq has
read already, reads nothing more, and returns (`abandonAsked`), as it does
for a close (below); `abandon` clears the request. The blocking facade has no `Canceller`, since nothing but
the call runs on its thread to trigger one. But the batch's own row
callbacks and notification handlers run there, inside the call, and can
release its connection: the facade keeps the batch in flight on its binding
too, a release there only asks, and the call abandons the batch after the
step returns, drains it before it returns, and then finishes the release.

Closing the connection from that code is the same hazard: `close` would
free the libpq connection under the step that runs the code, which goes on
with it. So `close`, called while a step of the connection's batch runs
(`stepping`), only asks for it (`closeAsked`): the step reads nothing more
once the code has returned, closes the connection on its way out, and
raises `PgConnectionError` (08003, `closedInStep`), whichever adapter called
it, so no adapter takes part. No drain follows, since the connection is
closed; its pool replaces it on release.

Other code of the thread, such as another task on an event loop, may close
the connection while its batch waits for the socket. `close` then closes it
at once, which takes the socket off the adapter's loop (`unbind`). An
adapter's `unbind` ends a wait still armed on the socket as though the
socket were ready (the chronos adapter and the std/asyncdispatch adapter
alike), since the loop would never complete it once the socket is
unregistered; the batch's next step finds the connection closed and fails
with `PgConnectionError` (08003, `closedInFlight`), and the batch has
ended. A wait for notifications that the close wakes fails the same way.

A row callback or a notification handler that raises abandons its batch
too, since the rest of the batch is unread and must not reach the
connection's next batch. The step raises what that code raised, unchanged,
with the connection still busy, and says so (`callerRaised`); the adapter
then abandons the batch (`abandon`), which drains as after a deadline, and
raises the error on to the batch's caller. On an event loop the drain goes
on without the caller, and a batch started on the connection meanwhile
waits for it; the blocking facade drains before the call returns. A
handler that raises after the batch has read its Sync's result leaves
nothing to drain.

## Errors and cancellation

The core raises the library's errors, and what the caller's own code raises
(row callbacks and notification handlers, which run inside `step`, and a
re-resolver, which runs inside a procedure). Every error of the library
derives from `PgError` and is of one of its kinds (`core/types.nim`,
ERRORS; the user guide's [Errors](../users/README.md#errors) says when each
is raised). The core and the adapters build them only with the
constructors there (`connectionError`, `serverError`, `pipelineAborted`,
`poolRefused`, `deadlineExceeded`, `usageError`), so that each kind, and
the SQLSTATE it carries, is decided in one place;
`tests/conformance/t_error_kinds.nim` checks the kind and the SQLSTATE of
each on every adapter. The methods an
adapter overrides (`unbind`, `deliver`) raise nothing, so that the core's
bookkeeping around them always completes. chronos checks what an async
procedure raises: the chronos adapter declares `PgError` and
`CancelledError`, and `CatchableError` where the caller's code runs.

When a caller stops waiting (a cancelled chronos future), the adapter tells
the core: it calls `abandon` on a handshake on the loop, sets `abandoned` on
a handshake off the loop, abandons a batch (which then drains, as after a
deadline: [Deadlines, cancellation and the drain](#deadlines-cancellation-and-the-drain)),
ends a pool's waiting caller's wait (`endWait`, and gives back a connection
handed over meanwhile), and answers a procedure's step with the
cancellation (above).

## Writing an adapter

An adapter module imports the core, re-exports `core/surface.nim`, and
provides the procedures that wait: `connectPg`, `runBatch` and the
one-statement procedures, `listen`, `pumpNotifications`, a rotating
target's `connect`, and a pool's `newPgPool`, `selfTest`, `start`,
`acquire`, `release` and `refill`. Each is a short loop over the core: ask
for a need, wait for it, call the core again. Its `connectPg` creates each
connection with the core's `newConnection` before it does anything else,
which refuses a libpq older than 17 (`PgUsageError`; core/connection.nim,
THE LIBPQ FLOOR), so no adapter checks libpq's version itself. Its own
state hangs on the core's objects through `ConnBinding` and `PoolBinding`,
and its waiting callers are `PoolWaiter`s.

## The conformance suite

`tests/conformance/` holds one suite that every adapter must pass: batches,
owned and borrowed results, the three profiles and the negative control,
LISTEN, errors, and a batch abandoned while its statement runs, by its
deadline and, where the adapter offers them, by its `Canceller` and by
cancelling its future, on PostgreSQL 16 and 17, directly and through
PgBouncer.
The suite is written against no event loop (`conformance_suite.nim`): it
drives an adapter through a `ConformanceAdapter`, one procedure per
operation, which runs the adapter's operation to its end. An adapter joins
the suite with a module that builds one (like `adapter_asyncdispatch.nim`)
and an entry in `adapters` (`t_conformance.nim`). The program prints how
many cases each adapter ran, and fails unless each ran, case by case, the
counts pinned for the matrix (`pinnedRuns`, none of a case the adapter does
not offer, `onlyOn`): written down rather than
computed from the cases' own filters, so that a filter narrowed by mistake
fails the check instead of shrinking what it expects. Beside it, `t_adapter_isolation.nim` shows that a connection or a
pool reached through another adapter's module is refused, and
`t_error_kinds.nim` that each error, on every adapter, is of its kind and
carries its SQLSTATE.

## Choosing an adapter

A program chooses the library's event loop by the adapter module it
imports, and by nothing else: the library reads no build-wide define and
sets none. faststreams chooses its own async layer by a build-wide define,
which an application, or a host that embeds one, may set for faststreams'
sake; the library imports faststreams selectively, so that faststreams'
async names never reach a module that imports the library. Each adapter
works alone, and one program may use several, each in modules of its own.
`tests/matrix/t_adapter_matrix.nim` builds and runs programs that use each
adapter alone and all together under each value of faststreams' define,
and checks that no source of the library and no build configuration names
that define.
