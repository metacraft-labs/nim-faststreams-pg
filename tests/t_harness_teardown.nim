# SPDX-License-Identifier: Apache-2.0

## The test harness leaves nothing behind when a run fails or dies.
##
## Scenarios
## - A start that fails part-way: PgBouncer fails to start after the
##   PostgreSQL cluster is already running. `startHarness` raises
##   `HarnessError`, and by then every server it had started has exited and
##   the run's directory is gone.
## - The directories of dead runs: at start, a run removes every
##   `faststreams-pg-*` directory whose owner lock it can take and that is
##   older than a minute. A directory whose lock is held, one younger than a
##   minute, one marked `keep` and one with another name all stay.
## - Runs started from different `nix develop` shells, each with a private
##   `TMPDIR` (`nix-shell.<random>`), put their directories in the caller's
##   `TMPDIR`, where the sweep of every later run can find them.
## - A test process that dies without any teardown (Linux): the servers it
##   started receive their parent-death signal and exit.
##
## Set-up: the first scenario starts one PostgreSQL 17 cluster with the dev
## shell's servers. The second works on directories made under a scratch
## directory of its own. The third runs this program a second time as a
## helper that starts `sleep 300` through the harness and then kills itself
## with SIGKILL.
##
## Stand-ins, and why:
## - The PgBouncer of the first scenario is a shell script: it answers
##   `--version` with the real PgBouncer's answer, so the harness accepts it,
##   and exits with an error when started. A real PgBouncer cannot be made to
##   fail at exactly that step on demand; the failure under test is the
##   harness's reaction, not PgBouncer's.
## - The child of the third scenario is `sleep`, not a server: what is under
##   test is the kernel's parent-death signal, which does not depend on the
##   program receiving it, and `sleep` cannot exit on its own before the
##   assertion.
##
## Vacuity guards and negative controls:
## - The first scenario's error names the PgBouncer instance that failed to
##   start, and its list of started servers has the postmaster in it, so the
##   failure happened after a server was running and the teardown had
##   something to stop.
## - The live and the dead run directories of the second scenario are
##   identical (both old, neither kept) except for the held lock, and the
##   dead one is removed, so the sweep does remove directories and the lock
##   alone keeps the live one.
## - In the third scenario the child is checked to be alive while the helper
##   lives, so its later absence is the helper's death taking it along.

import std/[os, posix, strutils, tempfiles, times, unittest]
import harness
import harness/[procs, rundir]

const helperFlag = "--helper-start-child-then-die"

proc isGone(pid: Pid): bool =
  ## Whether `pid` has exited: no such process, or (on Linux) a zombie that
  ## nobody has reaped yet.
  if kill(pid, 0) != 0:
    return osLastError() == OSErrorCode(ESRCH)
  when defined(linux):
    try:
      let stat = readFile("/proc/" & $pid & "/stat")
      stat.rsplit(')', maxsplit = 1)[1].strip.startsWith("Z")
    except IOError, OSError:
      true
  else:
    false

proc waitFor(path: string; seconds = 30): bool =
  ## Waits up to `seconds` for `path` to exist.
  let deadline = epochTime() + seconds.float
  while not fileExists(path):
    if epochTime() >= deadline:
      return false
    sleep(10)
  true

proc helperMain(dir: string) =
  ## The helper process of the third scenario: start `sleep 300`, publish its
  ## pid, wait for the go-ahead, then die without any teardown.
  let sleepExe = findExe("sleep", followSymlinks = false)
  let child = spawnChild("sleep", sleepExe, ["300"], dir / "sleep.log",
                         SIGKILL)
  writeFile(dir / "child.pid.tmp", $child.pid)
  moveFile(dir / "child.pid.tmp", dir / "child.pid")
  discard waitFor(dir / "go")
  discard kill(getpid(), SIGKILL)

if paramCount() == 2 and paramStr(1) == helperFlag:
  helperMain(paramStr(2))
  quit(1) # Not reached: the helper kills itself.

suite "harness: teardown after failures":
  test "a start that fails part-way stops its servers and removes its files":
    let scratch = createTempDir("harness-teardown-test-", "")
    defer:
      removeDir(scratch)
    let realPgbouncer = getEnv("FASTSTREAMS_PG_TEST_PGBOUNCER")
    require realPgbouncer.len > 0
    let standIn = scratch / "pgbouncer"
    let script = [
      "#!/bin/sh",
      "if [ \"$1\" = --version ]; then",
      "  exec '" & realPgbouncer & "' --version",
      "fi",
      "echo 'stand-in: refusing to start' >&2",
      "exit 1"]
    writeFile(standIn, script.join("\n") & "\n")
    setFilePermissions(standIn, {fpUserRead, fpUserWrite, fpUserExec})

    var cfg = defaultConfig()
    cfg.majors = @[17]
    cfg.bouncers = @[standardBouncers[0]]
    cfg.pgbouncerExe = standIn
    cfg.keep = false
    var failure: ref HarnessError
    try:
      var h = startHarness(cfg)
      h.stop()
    except HarnessError as e:
      failure = e
    require failure != nil
    check "PgBouncer tx256 exited during start" in failure.msg
    check "stand-in: refusing to start" in failure.msg
    check failure.startedPids.len == 2 # the postmaster and the stand-in
    for pid in failure.startedPids:
      check isGone(pid)
    check failure.runDir.len > 0
    check not dirExists(failure.runDir)

  test "the directories of dead runs are removed, and only those":
    let base = createTempDir("harness-sweep-test-", "")
    defer:
      removeDir(base)
    let old = getTime() - initDuration(minutes = 2)
    proc runDirAt(name: string): string =
      ## A run directory with an unlocked owner lock two minutes old.
      result = base / name
      createDir(result)
      writeFile(result / "owner.lock", "")
      setLastModificationTime(result / "owner.lock", old)

    let dead = runDirAt("faststreams-pg-dead0000")
    var live = createRunDir(base) # locked by this process until released
    setLastModificationTime(live.path / "owner.lock", old)
    let young = base / "faststreams-pg-young000"
    createDir(young)
    writeFile(young / "owner.lock", "")
    let kept = runDirAt("faststreams-pg-kept0000")
    writeFile(kept / "keep", "")
    let other = runDirAt("another-tool-0000")

    let removed = sweepAbandonedRuns(base)
    check removed == @[dead]
    check not dirExists(dead)
    check dirExists(live.path)
    check dirExists(young)
    check dirExists(kept)
    check dirExists(other)
    live.release()
    check not dirExists(live.path)

  test "runs from different nix develop shells share one directory":
    let base = createTempDir("harness-base-test-", "")
    let saved = getEnv("TMPDIR")
    defer:
      putEnv("TMPDIR", saved)
      removeDir(base)
    let shell = base / "nix-shell.AbC123"
    let other = base / "other"
    createDir(shell)
    createDir(other)
    putEnv("TMPDIR", shell)
    check runBase() == base
    putEnv("TMPDIR", other) # an ordinary TMPDIR is used as it is
    check runBase() == other

  test "the servers of a test that dies without teardown exit (Linux)":
    when not defined(linux):
      echo "    not applicable: only Linux has a parent-death signal"
      skip()
    else:
      let dir = createTempDir("harness-orphan-test-", "")
      defer:
        removeDir(dir)
      var helper = spawnChild("helper", getAppFilename(), [helperFlag, dir],
                              dir / "helper.log", SIGKILL)
      require waitFor(dir / "child.pid")
      let child = Pid(parseInt(readFile(dir / "child.pid")))
      check not isGone(child) # alive while the helper lives
      writeFile(dir / "go", "")
      check helper.waitExit(initDuration(seconds = 10))
      check helper.describeExit == "signal 9"
      var gone = false
      for _ in 1 .. 500:
        if isGone(child):
          gone = true
          break
        sleep(10)
      check gone
      if not gone:
        discard kill(child, SIGKILL)
