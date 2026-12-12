# SPDX-License-Identifier: Apache-2.0

## Test switches: the faults the test suite injects into the library to show
## that each test can fail, and stand-ins for what a test cannot bring about
## on cue: work that is slow, a libpq that is not thread-safe or older than
## the library needs, and an event loop that the system refuses.
##
## They exist only in a build with `-d:faststreamsPgTestSwitches`, which the
## test programs are compiled with (tests/config.nims). Every read of a
## switch sits inside `when defined(faststreamsPgTestSwitches)`, so a build
## without the define holds neither the reads nor the code they select. In a
## build with it, an unset variable means the library's own behaviour: a test
## program runs as the product unless a variable is set, which the tests do
## only in child processes of their own.
##
## - `FASTSTREAMS_PG_TEST_HANDSHAKE_MS=<milliseconds>` blocks the thread that
##   runs a connection's handshake for that long: the event loop's thread for
##   an on-loop connect, the helper thread for an off-loop one. It stands in
##   for the CPU work libpq does there (SCRAM, TLS) at a size no host's noise
##   can hide.
## - `FASTSTREAMS_PG_TEST_CANCEL_MS=<milliseconds>` blocks the thread that
##   sends a cancel request for that long before it sends it: the event
##   loop's thread for a cancel sent on the loop, the helper thread for one
##   sent off it (core/cancel.nim). It stands in for the CPU work of the
##   cancel connection's TLS handshake at a size no host's noise can hide.
## - `FASTSTREAMS_PG_TEST_PREPARE` injects faults into how a batch prepares
##   named statements (core/batch.nim): `per_use` prepares a statement again at
##   each use in its batch; `evict_early` forgets a statement the session's
##   cache evicts as soon as its Close is queued, even when the server then
##   skips the Close; `deallocate` evicts a statement with SQL `DEALLOCATE`,
##   a statement of the batch, instead of a Close at the protocol level;
##   `drop_parse_error` drops the error of a Parse the server refused and
##   reports the statement it prepares aborted; and `undo_oldest_first`
##   undoes what the commands the server failed or skipped did to the
##   connection's record of prepared statements oldest first, instead of
##   newest first.
## - `FASTSTREAMS_PG_TEST_BORROWED=copy` hands a row callback a copy of the
##   row instead of a view into libpq's result (core/batch.nim).
## - `FASTSTREAMS_PG_TEST_OFFLOOP` injects faults into opening a connection
##   off the loop (core/connection.nim): `no_connect_timeout` gives an
##   off-loop handshake the connection string without the appended
##   `connect_timeout`; `names_on_loop` opens a target that names a host
##   on the loop when the caller did not ask for a helper thread; and
##   `keep_at_deadline` leaves open a connection the helper thread
##   delivered when the loop gives up on it in the same turn (`timedOut`).
## - `FASTSTREAMS_PG_TEST_RERESOLVE` injects faults into credential
##   re-resolution: `no_retry`, `stale`, `unbounded`, `widen`, `no_sasl` and
##   `echo_candidate` (core/rotating_target.nim) and `selftest_bypass`
##   (core/selftest.nim).
## - `FASTSTREAMS_PG_TEST_VERIFIED_TLS` injects faults into the verified-TLS
##   policy: `skip`, `ignore_env`, and `libpq_message`, which adds libpq's
##   own message (it can quote the password) to the refusal of a string
##   libpq cannot parse (core/verified_tls.nim); and `selftest_uncaught`, which
##   lets the policy's refusal escape a pool's self-test, so that `start`
##   raises it and the pool records no refusal (core/selftest.nim).
## - `FASTSTREAMS_PG_TEST_ERRORS` injects faults into which kind of error the
##   library raises, and with which SQLSTATE (core/types.nim, ERRORS):
##   `outside` raises a pool's refusal, an `acquire`'s deadline and the
##   verified-TLS policy's refusal as errors that do not derive from
##   `PgError` (`OutsideError`); `server_as_connection` raises a statement
##   the server rejected as a `PgConnectionError`, with the server's
##   SQLSTATE (`raiseFor`); `connection_without_sqlstate` leaves every
##   `PgConnectionError` without its SQLSTATE; and `dispatcher_unwrapped`
##   lets a failed call of the std/asyncdispatch dispatcher reach the
##   caller as the dispatcher raised it, not as a `PgConnectionError`, and
##   skips what the adapter cleans up after it (asyncdispatch.nim, ERRORS);
##   and `keep_traceback` keeps the async traceback std/asyncdispatch
##   appends to an error's message in the reason a pool's self-test records
##   (core/selftest.nim, `reasonOf`);
##   `drop_fields` reads only the severity, the SQLSTATE and the primary
##   message of a server's error or notice, and leaves every other field
##   empty (core/types.nim, `readServerFields`); and `notices_to_stderr`
##   leaves libpq's default notice receiver in place, which writes every
##   notice to stderr, instead of the connection's own
##   (core/connection.nim, NOTICES).
## - `FASTSTREAMS_PG_TEST_DISPATCHER=<call>` stands in for a call of the
##   event loop's dispatcher that the system refuses, which no test can
##   bring about on cue without starving the whole process of descriptors:
##   the std/asyncdispatch adapter's call of that name (`register`,
##   `addRead`, `addWrite`, `addEvent`, or another it makes through
##   `dispatcher`) raises an `OSError` instead of reaching the dispatcher
##   (`dispatcherStandIn`; asyncdispatch.nim, ERRORS), and the chronos
##   adapter's (`register2`, `addReader2`, `addWriter2`) returns the same
##   error without reaching it (chronos.nim, ERRORS).
## - `FASTSTREAMS_PG_TEST_REDACT=password_token` masks a secret of a
##   connection string only in a whitespace-separated token that begins with
##   `password=`, and shows the rest of the string as written
##   (private/conninfo.nim).
## - `FASTSTREAMS_PG_TEST_GUARD` injects faults into the checks that keep a
##   connection or a pool on its own thread, process and adapter
##   (core/ownership.nim): `no_thread_check` lets another thread use it,
##   `no_process_check` lets a child forked from its process use it,
##   `no_adapter_check` lets another adapter's module use it; and into the
##   checks of libpq itself (core/connection.nim): `no_threadsafe_check`
##   starts an off-loop handshake's helper thread without asking libpq
##   whether it is thread-safe, and `no_version_check` opens a connection
##   without asking libpq's version (THE LIBPQ FLOOR).
## - `FASTSTREAMS_PG_TEST_BLOCKING` injects faults into the blocking facade
##   (blocking.nim): `no_deadline` waits for a socket or a helper thread
##   without the core's deadline; `keep_late` never closes the connection of
##   an off-loop handshake the facade gave up on, nor joins its thread;
##   `refill_sleeps` sleeps through the refill's wait after a failed
##   replacement inside the call; and `refill_in_acquire` runs a warm pool's
##   refill when `acquire` would wait.
## - `FASTSTREAMS_PG_TEST_CHRONOS` injects faults into what the chronos
##   adapter does when a future of its is cancelled (chronos.nim):
##   `keep_batch` leaves a cancelled batch in flight on its connection,
##   neither cancelled on the server nor drained;
##   `keep_handshake` leaves a connection being opened on the loop open;
##   `keep_late` leaves open a connection a helper thread delivers after
##   its caller stopped waiting; `no_unwind` drops a procedure where it
##   waits instead of unwinding it; and `lose_delivered` drops a connection
##   a release handed to an `acquire` in the turn it was cancelled; and
##   `keep_replaced`, while a connection opens on the loop, keeps its socket
##   registered across libpq's next call and forgets a socket libpq
##   replaced without taking it off the dispatcher (chronos.nim, Sockets);
##   `keep_armed_on_cancel` leaves the callbacks of a cancelled wait for a
##   socket armed on it (chronos.nim, `arm`).
##   Two more
##   inject faults into what it does when the dispatcher refuses to watch a
##   socket (chronos.nim, ERRORS): `drop_os_message` leaves the OS error's
##   message out of the `PgConnectionError` raised in its place, and
##   `arm_as_ready` counts a refused wait as the socket being ready, so
##   that the operation steps and waits again instead of failing.
## - `FASTSTREAMS_PG_TEST_STATEMENTS` injects faults into what a batch
##   checks of its statements and into scripts (core/batch.nim,
##   core/prepare_script.nim): `catalog_unchecked` sends a statement outside
##   its pool's catalog; `external_anywhere` runs an external statement on a
##   connection of any profile; `body_normalized` folds the white space of
##   a `PREPARE` script's bodies; `accept_other` skips a statement other
##   than `PREPARE` in such a script instead of refusing the script; and
##   `script_in_pipeline` sends a script without leaving pipeline mode,
##   which libpq then refuses as several commands in one statement.
## - `FASTSTREAMS_PG_TEST_HOOK` injects faults into a pool's on-connect hook
##   (core/rotating_target.nim): `hook_skipped` runs no hook, and
##   `hook_refusal_ignored` hands out a connection whose hook raised.
## - `FASTSTREAMS_PG_TEST_SETTINGS` injects faults into what follows a
##   statement (core/batch.nim): `session_wide` sends a statement's settings
##   with `set_config(name, value, false)`, which outlives its transaction;
##   and `rollback_always` makes `rollbackIfOpen` send `ROLLBACK` whatever
##   the transaction status.
## - `-d:faststreamsPgTestSelection=<fault>` is a compile-time switch, read
##   when the library is built (core/types.nim), since the rules its faults
##   break are decided then; tests/matrix/t_adapter_matrix.nim builds the
##   programs of its matrix with it, when `FASTSTREAMS_PG_TEST_SELECTION`
##   names a fault. `export_faststreams` imports faststreams whole and
##   exports it, so that the async names faststreams chooses by its
##   build-wide define reach every module that imports the library; and
##   `read_loop_define` reads that define and refuses to build unless it is
##   unset.
## - `FASTSTREAMS_PG_TEST_POOL` injects faults into a pool (core/pool.nim):
##   `lose_handover` ends an `acquire`'s wait without the connection a
##   release handed it in the turn its timeout fired, which the caller then
##   never holds (`endWait`); and `retry_cancelled` lets a refill that its
##   adapter unwinds retry the cancellation like a failed replacement, as
##   often as 16 times so that the faulty run ends (`refillProcedure`).
## - `FASTSTREAMS_PG_TEST_LIBPQ_THREADSAFE=0` stands in for a libpq built
##   without thread safety: the library reads `PQisthreadsafe()` as 0
##   (core/connection.nim). Every libpq the library supports is
##   thread-safe, so no other way shows what the library does with one that
##   is not.
## - `FASTSTREAMS_PG_TEST_LIBPQ_VERSION=<number>` stands in for a libpq of
##   another version: the library reads `PQlibVersion()` as that number,
##   such as 160013 for libpq 16.13 (core/connection.nim, THE LIBPQ FLOOR).
##   The test programs run with the libpq 17 they are linked against, and
##   this shows what the library does with an older one without loading
##   it.
## - `FASTSTREAMS_PG_TEST_SOCKET` injects faults into how the adapters let go
##   of a socket libpq closed by itself: `keep_dropped` leaves the adapter's
##   registration of it in place until the connection is closed
##   (core/connection.nim, `followSocket`); and `keep_armed` lets the
##   std/asyncdispatch adapter call the core with a callback still armed
##   on the socket (asyncdispatch.nim, `disarm`); `keep_armed_at_batch` does
##   so only before a batch's first call into the core (`runBatch`).
## - `FASTSTREAMS_PG_TEST_CANCEL` injects faults into what follows a batch's
##   deadline (core/cancel.nim): `no_drain` lets the connection be used
##   again as soon as its cancel has completed, with the rest of the batch
##   unread;
##   `no_cancel` sends no cancel, and only reads the rest of the batch;
##   `keep_after_grace` keeps a connection whose drain did not end within
##   the grace period; `cancel_on_loop` sends the cancel of a connection
##   opened off the loop on the loop, as for any other; and in the
##   event-loop adapters, `no_wait_for_drain`
##   starts a batch on a draining connection without waiting for the drain
##   to end, and `release_at_once` gives a draining connection back to its
##   pool at once instead of when its drain ends (asyncdispatch.nim and
##   chronos.nim, DEADLINES); in every adapter, `release_ignores_flight`
##   gives a connection whose batch is in flight back to its pool at once,
##   its batch left as it is, instead of abandoning the batch
##   (ABANDONING A BATCH), so that a release from the batch's row callback
##   has the pool close the connection under the batch's step (blocking.nim,
##   Releasing from a callback);
##   `close_at_once` closes a connection from a row callback or a
##   notification handler of its batch at once, inside the batch's step,
##   which goes on with the libpq connection that frees (core/connection.nim,
##   CLOSING A CONNECTION); `close_strands_batch` leaves an operation that
##   waits on a connection's socket as it is when other code closes the
##   connection: the std/asyncdispatch adapter does not wake its wait, and
##   the core reads the closed connection as a lost one (08006) instead of
##   failing with 08003 (core/connection.nim, `closeStrands`);
##   `callbacks_after_abandon` lets a batch's step go on calling its row
##   callbacks and notification handlers, for what libpq has read already,
##   after a release or the batch's `Canceller` asked for the batch to be
##   abandoned (core/connection.nim, `abandonAsked`);
##   `cancel_other_connection` sends a batch's cancel request with the
##   cancel key of another connection of the same thread, the one created
##   most recently that is still open, instead of its own, so that the
##   request reaches whatever that connection runs
##   (core/cancel.nim, `createCancelConnection`);
##   `cancel_unawaited` sends every cancel from a helper thread, and
##   counts it completed as soon as that thread has started, so that a
##   drain keeps its connection once the batch has been read to its end
##   while the cancel request may still be on its way to the server, where
##   it can cancel the connection's next statement (core/cancel.nim,
##   `startCancelThread`);
##   `raising_callback_frees` frees the connection of a batch whose row
##   callback or notification handler raised, with the rest of the batch
##   unread, instead of abandoning and draining the batch (core/batch.nim,
##   A RAISING CALLBACK);
##   and in the core, `ignore_canceller` triggers a `Canceller` without
##   waking the batches it was given, `canceller_checked_early` looks
##   at a batch's `Canceller` only before the batch waits for an earlier
##   drain, as the adapters once did, so that one triggered meanwhile is
##   missed (core/cancel.nim, asyncdispatch.nim, chronos.nim),
##   `foreign_canceller` lets the event-loop adapters accept a batch given
##   a `Canceller` another thread created, whose `cancel` then reaches the
##   batch from that thread (core/cancel.nim, `checkOwner`), and
##   `drain_wait_ignores_canceller` has a batch that waits for an earlier
##   batch's drain wait it out although its `Canceller` was triggered
##   meanwhile, and fail only once the drain has ended (asyncdispatch.nim
##   and chronos.nim, `waitForDrain`).

const
  handshakeDelaySwitch* = "FASTSTREAMS_PG_TEST_HANDSHAKE_MS"
  prepareSwitch* = "FASTSTREAMS_PG_TEST_PREPARE"
  borrowedSwitch* = "FASTSTREAMS_PG_TEST_BORROWED"
  offLoopSwitch* = "FASTSTREAMS_PG_TEST_OFFLOOP"
  reresolveSwitch* = "FASTSTREAMS_PG_TEST_RERESOLVE"
  verifiedTlsSwitch* = "FASTSTREAMS_PG_TEST_VERIFIED_TLS"
  redactSwitch* = "FASTSTREAMS_PG_TEST_REDACT"
  guardSwitch* = "FASTSTREAMS_PG_TEST_GUARD"
  libpqThreadsafeSwitch* = "FASTSTREAMS_PG_TEST_LIBPQ_THREADSAFE"
  libpqVersionSwitch* = "FASTSTREAMS_PG_TEST_LIBPQ_VERSION"
  blockingSwitch* = "FASTSTREAMS_PG_TEST_BLOCKING"
  chronosSwitch* = "FASTSTREAMS_PG_TEST_CHRONOS"
  selectionSwitch* = "FASTSTREAMS_PG_TEST_SELECTION"
  poolSwitch* = "FASTSTREAMS_PG_TEST_POOL"
  socketSwitch* = "FASTSTREAMS_PG_TEST_SOCKET"
  errorsSwitch* = "FASTSTREAMS_PG_TEST_ERRORS"
  dispatcherSwitch* = "FASTSTREAMS_PG_TEST_DISPATCHER"
  cancelSwitch* = "FASTSTREAMS_PG_TEST_CANCEL"
  cancelDelaySwitch* = "FASTSTREAMS_PG_TEST_CANCEL_MS"
  statementsSwitch* = "FASTSTREAMS_PG_TEST_STATEMENTS"
  hookSwitch* = "FASTSTREAMS_PG_TEST_HOOK"
  settingsSwitch* = "FASTSTREAMS_PG_TEST_SETTINGS"

when defined(faststreamsPgTestSwitches):
  import std/[os, posix]

  type OutsideError* = object of CatchableError
    ## What the fault `outside` of `FASTSTREAMS_PG_TEST_ERRORS` raises in
    ## place of an error of the library: an error that does not derive from
    ## `PgError`.

  proc switchValue*(name: string): string =
    ## The switch's value; "" when it is not set.
    getEnv(name)

  proc raiseOutsideOnFault*(msg: string) =
    ## Under the fault `outside` of `FASTSTREAMS_PG_TEST_ERRORS`, raises an
    ## `OutsideError` with `msg`, where the caller would raise its own error
    ## with it; otherwise does nothing.
    if switchValue(errorsSwitch) == "outside":
      raise newException(OutsideError, msg)

  proc dispatcherStandIn*(call: string): ref OSError =
    ## What the stand-in `FASTSTREAMS_PG_TEST_DISPATCHER=<call>` raises in
    ## place of the dispatcher's `call`: the `OSError` the dispatcher raises
    ## when the process has run out of descriptors (EMFILE), as it does when
    ## it cannot create the thread's dispatcher. Its message names the
    ## stand-in, so that a test can tell it apart from any real failure.
    result = (ref OSError)(errorCode: EMFILE,
                           msg: osErrorMsg(OSErrorCode(EMFILE)) & " (" &
                                dispatcherSwitch & "=" & call & ")")
