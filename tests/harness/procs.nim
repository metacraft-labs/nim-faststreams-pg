# SPDX-License-Identifier: Apache-2.0

## Child processes started by the test harness.
##
## Every server and tool the harness runs is a direct child of the test
## program, started here with `fork(2)` and `execv(3)`. Its standard input is
## `/dev/null`, its standard output and error go to a log file, and its pid is
## the program's own, with no shell in between, so the harness signals and
## reaps exactly the process it started and nothing else.
##
## On Linux each child also gets a parent-death signal (`PR_SET_PDEATHSIG`,
## https://man7.org/linux/man-pages/man2/prctl.2.html). The kernel sends it to
## the child as soon as the thread that started the child exits, however it
## exits: a crash, a `quit`, a SIGKILL from a timeout. A test that dies
## without running its teardown therefore leaves no server running. The
## signal is set between `fork` and `execv` and survives `execv`; callers pass
## the signal each server treats as an immediate shutdown. Because it follows
## the starting *thread*, children are started only from the thread that runs
## the test. macOS has no equivalent: there, a test killed with SIGKILL can
## leave its children running (tests/harness/rundir.nim says what the next run
## cleans up).

import std/[monotimes, os, posix, strutils, times]

when defined(linux):
  var prSetPdeathsig {.importc: "PR_SET_PDEATHSIG",
                       header: "<sys/prctl.h>".}: cint
  proc prctl(option: cint; arg2, arg3, arg4, arg5: culong): cint {.
    importc, header: "<sys/prctl.h>".}

type
  ChildError* = object of CatchableError
    ## A child could not be started, or did not do what was asked of it.

  Child* = object    ## A process the harness started and must reap.
    name*: string    ## For messages: "postgres-16", "initdb-17".
    exe*: string
    pid*: Pid
    logPath*: string ## Its standard output and standard error.
    reaped*: bool    ## `waitpid` has collected its exit status.
    status*: cint    ## The raw wait status, once reaped.

const pollMs = 10

proc logTail*(path: string; lines = 40): string =
  ## The last `lines` lines of a log file, or a note saying why there are none.
  try:
    let all = readFile(path).splitLines()
    result = all[max(0, all.len - lines) .. ^1].join("\n")
  except IOError, OSError:
    result = "(no log at " & path & ")"

proc spawnChild*(name, exe: string; args: openArray[string];
                 logPath: string; deathSignal: cint): Child =
  ## Starts `exe` with `args` as a child of this process (see the module
  ## comment), its output appended to `logPath`. `deathSignal` is what the
  ## child gets when this thread exits first (Linux only).
  if not fileExists(exe):
    raise newException(ChildError, name & ": no executable at " & exe)
  var argv = allocCStringArray(@[exe] & @args)
  defer:
    deallocCStringArray(argv)
  let logFlags = O_WRONLY or O_CREAT or O_APPEND or O_CLOEXEC
  let logFd = posix.open(logPath.cstring, logFlags, Mode(0o600))
  if logFd < 0:
    raiseOSError(osLastError(), name & ": cannot open its log " & logPath)
  defer:
    discard posix.close(logFd)
  let nullFd = posix.open("/dev/null", O_RDONLY or O_CLOEXEC)
  if nullFd < 0:
    raiseOSError(osLastError(), name & ": cannot open /dev/null")
  defer:
    discard posix.close(nullFd)
  let parent = getpid()
  let pid = fork()
  if pid < 0:
    raiseOSError(osLastError(), name & ": fork failed")
  if pid == 0:
    # The child. Only async-signal-safe calls from here to `execv`: no Nim
    # allocation, no exceptions. Everything used was prepared before `fork`.
    when defined(linux):
      if prctl(prSetPdeathsig, culong(deathSignal), 0, 0, 0) != 0:
        exitnow(126)
      # The parent may have died before the signal was armed.
      if getppid() != parent:
        exitnow(126)
    if dup2(nullFd, 0) < 0 or dup2(logFd, 1) < 0 or dup2(logFd, 2) < 0:
      exitnow(126)
    discard execv(argv[0], argv)
    exitnow(127)
  result = Child(name: name, exe: exe, pid: pid, logPath: logPath)

proc dieWithParent*(signal: cint = SIGKILL) =
  ## Has this process get `signal` as soon as the thread that started it
  ## exits (Linux only, as for the harness's own children; module comment):
  ## for a test program's scenario that runs in a child process of its own
  ## and can hang, so that it never outlives the program that watches it.
  when defined(linux):
    discard prctl(prSetPdeathsig, culong(signal), 0, 0, 0)

proc running*(c: var Child): bool =
  ## Whether the child is still running. Reaps it when it has exited.
  if c.reaped:
    return false
  var status: cint
  let r = waitpid(c.pid, status, WNOHANG)
  if r == c.pid:
    c.reaped = true
    c.status = status
    return false
  if r < 0:
    # ECHILD: not our child any more (cannot happen for a child that only
    # this module reaps). Treat it as gone rather than wait forever.
    c.reaped = true
    c.status = -1
    return false
  true

proc waitExit*(c: var Child; timeout: Duration): bool =
  ## Waits up to `timeout` for the child to exit. True when it has.
  let deadline = getMonoTime() + timeout
  while c.running:
    if getMonoTime() >= deadline:
      return false
    sleep(pollMs)
  true

proc exitedCleanly*(c: Child): bool =
  ## The child exited by itself with status 0.
  c.reaped and c.status >= 0 and WIFEXITED(c.status) and
    WEXITSTATUS(c.status) == 0

proc describeExit*(c: Child): string =
  ## "exit status 1", "signal 9", or "still running", for messages.
  if not c.reaped:
    "still running"
  elif c.status < 0:
    "exit status unknown"
  elif WIFEXITED(c.status):
    "exit status " & $WEXITSTATUS(c.status)
  elif WIFSIGNALED(c.status):
    "signal " & $WTERMSIG(c.status)
  else:
    "wait status " & $c.status

proc stopChild*(c: var Child; signal: cint; grace: Duration) =
  ## Sends `signal` and waits up to `grace` for the child to exit; then sends
  ## SIGKILL and waits again. The child is reaped when this returns, unless
  ## even SIGKILL did not end it within five seconds, which raises.
  if not c.running:
    return
  discard kill(c.pid, signal)
  if c.waitExit(grace):
    return
  discard kill(c.pid, SIGKILL)
  if not c.waitExit(initDuration(seconds = 5)):
    let who = c.name & " (pid " & $c.pid & ")"
    raise newException(ChildError, who & " survived SIGKILL for 5 seconds")

proc runTool*(name, exe: string; args: openArray[string]; logPath: string;
              timeout = initDuration(seconds = 120)) =
  ## Runs a short-lived tool (initdb, openssl) to completion as a child, so it
  ## too dies with the test. Raises with the end of its log when it fails or
  ## runs longer than `timeout`.
  var child = spawnChild(name, exe, args, logPath, SIGKILL)
  if not child.waitExit(timeout):
    child.stopChild(SIGKILL, initDuration(seconds = 1))
    let what = name & " did not finish within " & $timeout
    raise newException(ChildError, what & "; its log:\n" & logTail(logPath))
  if not child.exitedCleanly:
    let what = name & " failed (" & child.describeExit & ")"
    raise newException(ChildError, what & "; its log:\n" & logTail(logPath))

proc toolExitCode*(exe: string; args: openArray[string];
                   logPath: string): int =
  ## Runs a probe (such as `pg_isready`) to completion and returns its exit
  ## status: 0 to 255, or -1 when it was killed by a signal.
  var child = spawnChild(extractFilename(exe), exe, args, logPath, SIGKILL)
  if not child.waitExit(initDuration(seconds = 30)):
    child.stopChild(SIGKILL, initDuration(seconds = 1))
    return -1
  if child.status >= 0 and WIFEXITED(child.status):
    WEXITSTATUS(child.status).int
  else:
    -1
