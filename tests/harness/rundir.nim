# SPDX-License-Identifier: Apache-2.0

## The directory a harness run keeps everything in, and the removal of the
## directories of runs that died.
##
## Each run gets a fresh directory `faststreams-pg-<random>` under the
## temporary directory (`TMPDIR`): data directories, sockets, certificates,
## configuration files and logs. A normal teardown removes it.
##
## `nix develop` gives every shell a temporary directory of its own,
## `nix-shell.<random>` inside the caller's `TMPDIR`, and leaves it behind.
## Runs go to the caller's directory instead (`runBase`): runs started from
## different shells then share one place, where a later run finds the
## directory of a dead one, and the Unix socket paths inside stay short
## enough (macOS's `TMPDIR` alone is about 50 characters).
##
## A run that dies without its teardown (SIGKILL, a crash, Ctrl-C) leaves its
## directory behind. Every run holds an exclusive `flock(2)` on the file
## `owner.lock` in its directory for as long as its process lives, and the
## kernel releases that lock when the process dies, however it dies. At start,
## a run removes every sibling directory whose lock it can take, which are
## exactly the directories of runs that are no longer alive. A directory
## younger than a minute is left alone, so the moment between creating a
## directory and locking it is never mistaken for a dead run. A directory
## holding a `keep` file is never removed: `FASTSTREAMS_PG_TEST_KEEP=1` asks a
## run to leave its files for inspection.
##
## Removing a dead run's directory also stops a PostgreSQL server that
## outlived it (possible on macOS, which has no parent-death signal): the
## postmaster checks its data directory's lock file about once a minute and
## shuts down when it is gone.

import std/[os, posix, strutils, tempfiles, times]

var lockEx {.importc: "LOCK_EX", header: "<sys/file.h>".}: cint
var lockNb {.importc: "LOCK_NB", header: "<sys/file.h>".}: cint
proc flock(fd, operation: cint): cint {.importc, header: "<sys/file.h>".}

const
  runPrefix* = "faststreams-pg-"
  lockName = "owner.lock"
  keepName = "keep"
  minimumAge = initDuration(minutes = 1)

type
  RunDirError* = object of CatchableError

  RunDir* = object ## The directory of one harness run, locked by this process.
    path*: string
    lockFd: cint

proc runBase*(): string =
  ## Where run directories go: the temporary directory, or the caller's when
  ## that is the private directory of a `nix develop` shell.
  result = getTempDir().strip(leading = false, chars = {'/'})
  if result.len == 0:
    result = "/"
  let parent = result.parentDir
  if result.extractFilename.startsWith("nix-shell.") and parent.len > 0 and
      dirExists(parent):
    result = parent

proc createRunDir*(base = runBase()): RunDir =
  ## A new run directory under `base`, locked for the life of this process.
  createDir(base)
  result.path = createTempDir(runPrefix, "", base)
  let lockPath = result.path / lockName
  let flags = O_RDWR or O_CREAT or O_EXCL or O_CLOEXEC
  result.lockFd = posix.open(lockPath.cstring, flags, Mode(0o600))
  if result.lockFd < 0:
    raiseOSError(osLastError(), "cannot create " & lockPath)
  if flock(result.lockFd, lockEx) != 0:
    raiseOSError(osLastError(), "cannot lock " & lockPath)
  # For a reader of the directory: which process owns it.
  writeFile(lockPath, $getpid() & "\n")

proc markKeep*(r: RunDir) =
  ## Leaves the directory in place at `release` and through later sweeps.
  writeFile(r.path / keepName, "")

proc release*(r: var RunDir) =
  ## Removes the directory (unless marked to keep) and drops the lock.
  if r.path.len == 0:
    return
  if not fileExists(r.path / keepName):
    removeDir(r.path)
  if r.lockFd >= 0:
    discard posix.close(r.lockFd)
    r.lockFd = -1

proc isAbandoned(dir: string): bool =
  ## Whether `dir` is the directory of a run that is no longer alive.
  let lockPath = dir / lockName
  if fileExists(dir / keepName) or not fileExists(lockPath):
    return false
  try:
    if getTime() - getLastModificationTime(lockPath) < minimumAge:
      return false
  except OSError:
    return false
  let fd = posix.open(lockPath.cstring, O_RDONLY or O_CLOEXEC)
  if fd < 0:
    return false
  # The lock is released again when `fd` is closed; by then the directory is
  # gone (or was not ours to remove).
  result = flock(fd, lockEx or lockNb) == 0
  discard posix.close(fd)

proc sweepAbandonedRuns*(base = runBase()): seq[string] =
  ## Removes the directories of dead runs under `base` and returns them.
  if not dirExists(base):
    return
  for kind, path in walkDir(base):
    if kind != pcDir or not path.extractFilename.startsWith(runPrefix):
      continue
    if isAbandoned(path):
      try:
        removeDir(path)
        result.add path
      except OSError:
        discard # Not ours to remove (another user's, or busy): leave it.
