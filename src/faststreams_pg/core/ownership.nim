# SPDX-License-Identifier: Apache-2.0

## Which thread and which process a connection or a pool belongs to, and
## the check that refuses its use anywhere else.
##
## A connection, and a pool with its connections, belongs to the thread
## that created it and to the process that created it:
## * Its socket is registered with that thread's event loop, and its libpq
##   state is used without locks. libpq allows a connection to be used by
##   one thread at a time (https://www.postgresql.org/docs/17/libpq-threading.html),
##   and the library hands a connection from one thread to another only
##   while it opens one off the loop, before anything else can reach it
##   (core/connection.nim, OPENING A CONNECTION).
## * A process forked from it shares its sockets: each of the child's file
##   descriptors refers to the same open file as the parent's
##   (https://pubs.opengroup.org/onlinepubs/9699919799/functions/fork.html).
##   What a child sends on a connection reaches the parent's session, its
##   reads take the parent's replies, and closing the connection ends the
##   parent's session, since libpq first sends the server a Terminate
##   message (https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-TERMINATION).
## Each object records both when it is created (`Owner`), and its operations
## check them before anything else (`checkOwner`), raising `PgUsageError`
## rather than corrupting libpq's state or the parent's sessions.
##
## The process is known by its id (`getpid`), which a forked child has of
## its own. The thread is known by Nim's `getThreadId`, which Nim caches
## per thread, so that a forked child inherits its value from the thread
## that forked: the process is therefore checked first.
##
## TEST BUILDS (private/test_switches.nim) read `FASTSTREAMS_PG_TEST_GUARD`:
## `no_thread_check` and `no_process_check` skip either check, the faults
## tests/unit/t_ownership_guard.nim must catch.

import std/posix
import ./types
when defined(faststreamsPgTestSwitches):
  import ../private/test_switches

type
  Owner* = object
    ## The thread and the process an object belongs to.
    pid: Pid
    thread: int

proc currentOwner*(): Owner =
  ## The calling thread, in the calling process.
  Owner(pid: getpid(), thread: getThreadId())

proc checkOwner*(o: Owner; what: string) =
  ## Raises `PgUsageError` unless the caller is the thread, in the process,
  ## that `o` names; `what` names the object in the message.
  var checkProcess, checkThread = true
  when defined(faststreamsPgTestSwitches):
    case switchValue(guardSwitch)
    of "no_process_check": checkProcess = false
    of "no_thread_check": checkThread = false
    else: discard
  if checkProcess:
    let pid = getpid()
    if pid != o.pid:
      raise usageError(what & " belongs to process " & $o.pid &
                       ", which created it, and cannot be used in process " &
                       $pid & ", forked from it: the two processes share " &
                       "its sockets")
  if checkThread:
    let thread = getThreadId()
    if thread != o.thread:
      raise usageError(what & " belongs to thread " & $o.thread &
                       ", which created it, and cannot be used on thread " &
                       $thread)
