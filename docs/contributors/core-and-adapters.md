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

| Module                     | Holds                                                                                       |
| -------------------------- | ------------------------------------------------------------------------------------------- |
| `core/types.nim`           | Profiles, statements, parameters, batch items and outcomes, owned results, borrowed rows.   |
| `core/ownership.nim`       | The thread and process an object belongs to, and the check that refuses its use elsewhere.  |
| `core/connection.nim`      | `PgConnection`; opening one on the loop or on a helper thread; closing; notifications.      |
| `core/batch.nim`           | The batch state machine: queueing, flushing, reading results, the record of prepared names. |
| `core/procedures.nim`      | Procedures: what takes several connections and batches in a row, written once (below).      |
| `core/rotating_target.nim` | Credential re-resolution, as a procedure.                                                   |
| `core/selftest.nim`        | A pool's self-test, as a procedure.                                                         |
| `core/pool.nim`            | `PgPool`: its bookkeeping, the decisions of acquire and release, its handshake and refill.  |
| `core/verified_tls.nim`    | The verified-TLS policy for connection strings.                                             |
| `core/surface.nim`         | The public interface every adapter re-exports.                                              |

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
  An adapter that stops waiting for a batch between two steps calls
  `abandon`: until the library can cancel a batch on the server and read the
  rest of it, the connection is closed, so that nothing of the abandoned
  batch reaches the next one.
- **A connection** is open, and busy while a batch or a notification wait
  uses it; broken once it failed (it is not used again); retired when its
  holder may finish with it but its pool must close it on release; and
  closed.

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
- `stepSleep`: wait some milliseconds (a pool's refill after a failure).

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
the core: it calls `abandon` on a handshake on the loop or on a batch, sets
`abandoned` on a handshake off the loop, ends a pool's waiting caller's
wait (`endWait`, and gives back a connection handed over meanwhile), and
answers a procedure's step with the cancellation (above).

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
LISTEN, and errors, on PostgreSQL 16 and 17, directly and through PgBouncer.
The suite is written against no event loop (`conformance_suite.nim`): it
drives an adapter through a `ConformanceAdapter`, one procedure per
operation, which runs the adapter's operation to its end. An adapter joins
the suite with a module that builds one (like `adapter_asyncdispatch.nim`)
and an entry in `adapters` (`t_conformance.nim`). The program prints how
many cases each adapter ran, and fails unless each ran, case by case, the
counts pinned for the matrix (`pinnedRuns`): written down rather than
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
