# SPDX-License-Identifier: Apache-2.0

## Runs of a test program with a fault injected into the library, and the
## outcome of each of its tests in such a run.
##
## A test program checks its acceptance criteria as std/unittest tests. To
## show that those tests can fail, it runs itself again as a child process
## with one of the library's test switches set
## (src/faststreams_pg/private/test_switches.nim), and asserts that the tests
## the fault must break failed in the child, while the tests that show the
## child really ran its cases still passed.
##
## A child knows it is one by `FASTSTREAMS_PG_TEST_CHILD_RESULTS`: the file to
## which it writes the outcome of every test it ran, as a JSON object from
## test name to `true` (passed) or `false`. It writes the file again after
## each test, so a child that crashes still reports what it ran. Test names
## must therefore be unique within a program.
##
## A child that can hang, because the fault it runs under makes the library
## spin or wait forever, is run with a timeout: once it has passed, the
## child is killed (SIGKILL), and what it reported until then is returned,
## so that the tests it never finished count as failed rather than hanging
## the program that runs it. A test program also runs a scenario that can
## hang or crash in a child of its own this way, under a watchdog, and
## reads what the child printed (`output`).
##
## Stand-ins: none. The child is the same test program, against servers of
## its own.

import std/[json, monotimes, os, osproc, posix, streams, strtabs, strutils,
            tables, tempfiles, times, unittest]

const childResultsVar* = "FASTSTREAMS_PG_TEST_CHILD_RESULTS"

type
  ResultRecorder = ref object of OutputFormatter
    path: string
    results: JsonNode

  ChildRun* = object
    results*: OrderedTable[string, bool] ## test name -> passed, in the order run
    output*: string                      ## its standard output and error, together
    exitCode*: int
    timedOut*: bool                      ## killed, still running at its timeout

proc isChild*(): bool =
  ## Whether this process is a child run of a test program.
  existsEnv(childResultsVar)

method suiteStarted(r: ResultRecorder; suiteName: string) {.gcsafe.} =
  discard

method testStarted(r: ResultRecorder; testName: string) {.gcsafe.} =
  discard

method failureOccurred(r: ResultRecorder; checkpoints: seq[string];
                       stackTrace: string) {.gcsafe.} =
  discard

method testEnded(r: ResultRecorder; testResult: TestResult) {.gcsafe.} =
  r.results[testResult.testName] = %(testResult.status == TestStatus.OK)
  try:
    writeFile(r.path, $r.results)
  except IOError:
    discard # the parent then finds the test missing, which fails it

method suiteEnded(r: ResultRecorder) {.gcsafe.} =
  discard

proc recordResultsIfChild*() =
  ## In a child run, records the outcome of every test that follows, besides
  ## printing them as usual. Call it before the first suite.
  if isChild():
    addOutputFormatter(defaultConsoleFormatter())
    addOutputFormatter(ResultRecorder(path: getEnv(childResultsVar),
                                      results: newJObject()))

proc readUntilExit(p: Process; timeoutMs: int; timedOut: var bool): string =
  ## The child's output, read until it closes it, which it does when it
  ## exits. A child still running after `timeoutMs` is killed, and its
  ## output read for at most five more seconds.
  let fd = p.outputHandle
  var deadline = getMonoTime() + initDuration(milliseconds = timeoutMs)
  var buf: array[4096, char]
  while true:
    let left = (deadline - getMonoTime()).inMilliseconds
    if left <= 0:
      if timedOut: break # killed, and still not closed: give up on it
      timedOut = true
      p.kill()
      deadline = getMonoTime() + initDuration(seconds = 5)
      continue
    var pfd = TPollfd(fd: fd, events: POLLIN)
    let n = posix.poll(addr pfd, Tnfds(1), cint(min(left, 100)))
    if n < 0 and osLastError() != OSErrorCode(EINTR): break
    if n <= 0: continue # a timeout or a signal: the deadline is judged above
    let got = posix.read(fd, addr buf[0], buf.len)
    if got < 0 and osLastError() == OSErrorCode(EINTR): continue
    if got <= 0: break # its end: the child has closed its output
    for i in 0 ..< got: result.add buf[i]

proc runChild*(env: openArray[(string, string)];
               args: openArray[string] = []; timeoutMs = -1): ChildRun =
  ## Runs this test program again, with `env` added to its environment (a
  ## variable given an empty value is removed), and returns what it reported.
  ## With `timeoutMs`, a child still running after that many milliseconds
  ## is killed (`timedOut`; module header).
  let dir = createTempDir("faststreams-pg-child-", "")
  defer: removeDir(dir)
  let resultsPath = dir / "results.json"
  let childEnv = newStringTable(modeCaseSensitive)
  for name, value in envPairs():
    childEnv[name] = value
  for (name, value) in env:
    if value.len > 0: childEnv[name] = value
    else: childEnv.del(name)
  childEnv[childResultsVar] = resultsPath
  let p = startProcess(getAppFilename(), args = args, env = childEnv,
                       options = {poStdErrToStdOut})
  try:
    if timeoutMs < 0:
      result.output = p.outputStream.readAll()
    else:
      result.output = readUntilExit(p, timeoutMs, result.timedOut)
    result.exitCode = p.waitForExit()
  finally:
    p.close()
  if fileExists(resultsPath):
    try:
      for name, passed in parseFile(resultsPath):
        result.results[name] = passed.getBool
    except JsonParsingError, IOError, OSError:
      discard # reported as no results, which fails the parent's checks

proc report*(run: ChildRun): string =
  ## The child's output for a failing test to print (`checkpoint`), indented,
  ## so that its lines cannot be taken for this program's own; `just test`
  ## reads this program's result lines from its output.
  let killed = if run.timedOut: ", killed at its timeout" else: ""
  "output of the child run (exit " & $run.exitCode & killed & "):\n" &
    indent(run.output, 6)
