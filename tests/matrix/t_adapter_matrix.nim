# SPDX-License-Identifier: Apache-2.0

## test_adapter_selection_rules: a program chooses the library's event loop
## by the adapter module it imports, and by nothing else
## (docs/contributors/core-and-adapters.md). faststreams, which the library
## builds on, chooses its own async layer by a build-wide define, which an
## application, or a host that embeds it, sets for faststreams' sake; the
## library must neither read nor set that define, and must import
## faststreams selectively, so that faststreams' async names never reach a
## module that imports the library.
##
## 1. THE SOURCES. No file of the library (src/) and no build configuration
##    of the repository (every .nims and .cfg file, and the nimble file)
##    names faststreams' define, in any spelling Nim takes for it: Nim
##    compares defines ignoring case and underscores. FALSIFIED by the same
##    scan on a planted tree: a module that tests the define, one that reads
##    its value, a config.nims and a nim.cfg that set it, each reported, and
##    a clean module not; VACUITY: an empty tree is refused, as reading
##    nothing.
## 2. THE BUILD MATRIX. Under each value of faststreams' define the pinned
##    faststreams knows (none, asyncdispatch, chronos), four programs build
##    and run against PostgreSQL 17, each printing its query's answer, which
##    is checked (tests/matrix/programs/): each adapter alone (the blocking
##    facade, the std/asyncdispatch adapter, the chronos adapter), and all
##    three in one program, each in a module of its own, as an application
##    may use more than one. The modules that use an event loop import it
##    themselves and use its names unqualified (`async`, `Future`,
##    `sleepAsync`, `waitFor`): under a define that selects the other loop,
##    those names would be ambiguous there if faststreams' async names
##    reached them through the library. VACUITY: twelve programs built and
##    ran.
##    Under `nginx`, the value an nginx host sets, the pinned faststreams
##    refuses to build itself (its async_backend module stops the build: it
##    knows no such value). Each program is checked to build and run there,
##    or else to fail only with faststreams' own refusal.
## 3. NEGATIVE CONTROL. A module that imports faststreams whole, together
##    with std/asyncdispatch, does not build under chronos, on the clashing
##    names: the clash the selective import avoids. The same module builds
##    and runs with the define unset.
##
## Falsifying mutations, each run by this program in a child process, which
## builds the programs of its matrix with the compile-time switch
## `-d:faststreamsPgTestSelection` (private/test_switches.nim), and only the
## programs the fault concerns (`FASTSTREAMS_PG_TEST_MATRIX_CELLS`):
## - `export_faststreams` (the library imports faststreams whole and exports
##   it): the std/asyncdispatch adapter's program fails to build under
##   chronos, the chronos adapter's under asyncdispatch, and the blocking
##   program under chronos too, where the facade's own module meets
##   chronos's names; while each adapter's program builds under the define
##   that selects its own loop.
## - `read_loop_define` (the library reads the define, under a name built at
##   compile time, and refuses any value but none): the programs fail to
##   build under asyncdispatch and chronos and build under none,
##   while the scan of the sources still passes: a scan of the text cannot
##   see such a read, and the matrix does.
##
## Stand-ins: none. The programs are real programs, built by the same
## compiler and run against a real PostgreSQL; the planted tree is a scratch
## directory of files.

import std/[exitprocs, os, osproc, sequtils, strutils, tables, tempfiles,
            unittest]
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults

const
  cellsVar = "FASTSTREAMS_PG_TEST_MATRIX_CELLS"
    ## a child run builds only these cells (`program@value`, comma-separated)
  targetVar = "FASTSTREAMS_PG_TEST_MATRIX_TARGET"
    ## the server the programs query
  values = ["none", "asyncdispatch", "chronos"]
    ## the values of faststreams' define the pinned faststreams knows
  programs = [("blocking_alone", "blocking: 42"),
              ("asyncdispatch_alone", "asyncdispatch: 42"),
              ("chronos_alone", "chronos: 42"),
              ("together", "together: 42 42 42")]
  defineSpelling = "asyncb" & "ackend"
    ## faststreams' define, as Nim compares defines: in lower case and
    ## without underscores (assembled, so this file does not carry it)
  skippedDirs = ["build", ".git", ".repro", "test-logs", "result", ".direnv"]
    ## build outputs and tools' state, which are not the repository's

let repoRoot = currentSourcePath().parentDir.parentDir.parentDir

# 1. The sources

proc buildFiles(dir, root: string; into: var seq[string]) =
  ## Every .nims, .cfg and .nimble file under `dir`, outside `skippedDirs`.
  for kind, path in walkDir(dir):
    case kind
    of pcDir:
      if path.relativePath(root) notin skippedDirs:
        buildFiles(path, root, into)
    of pcFile:
      if path.endsWith(".nims") or path.endsWith(".cfg") or
          path.endsWith(".nimble"):
        into.add path
    else: discard # links: the repository's own point at files it has anyway

proc scanned(root: string): tuple[files: int; findings: seq[string]] =
  ## The library's sources and the build configuration under `root`, and
  ## every line among them that names faststreams' define, in any spelling
  ## Nim takes for it (module header, 1).
  var paths: seq[string]
  if dirExists(root / "src"):
    for f in walkDirRec(root / "src"):
      if f.endsWith(".nim"): paths.add f
  buildFiles(root, root, paths)
  for f in paths:
    inc result.files
    let lines = readFile(f).splitLines()
    for i, line in lines:
      if defineSpelling in line.toLowerAscii.replace("_", ""):
        result.findings.add f.relativePath(root) & ":" & $(i + 1) & ": " & line

recordResultsIfChild()

const
  sourcesClean = "1. no source or build configuration names faststreams' define"
  scanCatches = "1. the scan reports each way a planted tree names the define"
  scanVacuity = "1. vacuity: the scan refuses an empty tree"

suite "test_adapter_selection_rules: 1. the sources":
  test sourcesClean:
    let (files, findings) = scanned(repoRoot)
    echo "    the scan read ", files, " files"
    checkpoint findings.join("\n")
    check files > 20
    check findings.len == 0

  test scanCatches:
    let dir = createTempDir("adapter-scan-", "")
    defer: removeDir(dir)
    let name = "async" & "Backend" # assembled, so this file does not carry it
    let planted = {
      "src/tests_it.nim": "when defined(" & name & "): discard\n",
      "src/reads_it.nim": "const v {.strdefine: \"" & name.toLowerAscii &
        "\".} = \"\"\n",
      "config.nims": "switch(\"define\", \"" & "async_" &
      "backend=chronos\")\n",
      "nim.cfg": "-d:" & name.toUpperAscii & ":nginx\n",
      "src/clean.nim": "echo \"selected by import\"\n"}
    for (path, content) in planted:
      createDir(parentDir(dir / path))
      writeFile(dir / path, content)
    let (files, findings) = scanned(dir)
    checkpoint findings.join("\n")
    check files == 5
    check findings.len == 4
    for path in ["src/tests_it.nim:1", "src/reads_it.nim:1", "config.nims:1",
                 "nim.cfg:1"]:
      check findings.anyIt(it.startsWith(path))

  test scanVacuity:
    let dir = createTempDir("adapter-scan-empty-", "")
    defer: removeDir(dir)
    check scanned(dir).files == 0

# 2. The build matrix, and 3. the negative control

type Cell = object
  program: string
  value: string ## faststreams' define; "" to leave it unset

proc label(c: Cell): string = c.program & "@" & c.value

proc testName(c: Cell): string =
  "2. " & c.program & " builds and runs with faststreams' define " & c.value

proc chosen(): seq[string] =
  ## The cells this run builds: those `cellsVar` names, or every one.
  let wanted = getEnv(cellsVar)
  if wanted.len > 0: wanted.split(',') else: @[]

proc wanted(c: Cell): bool =
  let only = chosen()
  only.len == 0 or c.label in only

type Built = object
  ok: bool       ## it built
  output: string ## what the compiler or the program printed
  ran: bool      ## it ran and printed its answer

proc build(c: Cell): Built =
  ## Builds the cell's program with the compiler on PATH, from the
  ## repository root (whose config.nims puts the library and its
  ## dependencies on the search path), and, when it built, runs it.
  let fault = getEnv(selectionSwitch)
  let suffix = if fault.len > 0: "-" & fault else: ""
  let value = if c.value.len > 0: c.value else: "unset"
  var args = @["c", "--hints:off", "--warnings:off",
               "--nimcache:" & repoRoot / "build" / "nimcache" /
                 ("matrix-" & c.program & suffix),
               "--out:" & repoRoot / "build" / "matrix" /
                 (c.program & "-" & value & suffix)]
  if c.value.len > 0: args.add "-d:" & "async" & "Backend=" & c.value
  if fault.len > 0: args.add "-d:faststreamsPgTestSelection=" & fault
  args.add repoRoot / "tests" / "matrix" / "programs" / (c.program & ".nim")
  createDir(repoRoot / "build" / "matrix")
  let compile = execCmdEx(quoteShellCommand(@["nim"] & args),
                          workingDir = repoRoot)
  result.output = compile.output
  result.ok = compile.exitCode == 0
  if not result.ok: return
  # The program finds its server in `targetVar`, set in this process's
  # environment, which it inherits.
  let exe = repoRoot / "build" / "matrix" / (c.program & "-" & value & suffix)
  let run = execCmdEx(quoteShellCommand([exe]))
  result.output = run.output
  result.ran = run.exitCode == 0

var cfg = defaultConfig()
cfg.majors = @[17]
cfg.bouncers = @[]
var h = startHarness(cfg)
try:
  putEnv(targetVar, h.target(h.cluster(17), tcp))

  var ranCells = 0
  suite "test_adapter_selection_rules: 2. the build matrix":
    for value in values:
      for (program, answer) in programs:
        let cell = Cell(program: program, value: value)
        if not cell.wanted: continue
        test cell.testName:
          let b = build(cell)
          checkpoint b.output
          check b.ok and b.ran
          check b.output.strip == answer
          if b.ok and b.ran and b.output.strip == answer: inc ranCells

  if chosen().len == 0:
    suite "test_adapter_selection_rules: 2. under nginx":
      for (program, answer) in programs:
        let cell = Cell(program: program, value: "nginx")
        test "2. " & program & " builds and runs with faststreams' define " &
            "nginx, or only faststreams refuses it":
          let b = build(cell)
          checkpoint b.output
          echo "    ", program, " under nginx: ",
               (if b.ok: "built" else: "refused by faststreams")
          if b.ok:
            check b.ran and b.output.strip == answer
          else:
            check "async_backend.nim" in b.output
            check "Unrecognized network backend: nginx" in b.output

    suite "test_adapter_selection_rules: 2. vacuity":
      test "2. vacuity: twelve programs built and ran":
        check ranCells == values.len * programs.len

    suite "test_adapter_selection_rules: 3. negative control":
      test "3. faststreams imported whole beside std/asyncdispatch does not build under chronos":
        let b = build(Cell(program: "faststreams_whole", value: "chronos"))
        checkpoint b.output
        check not b.ok
        check "ambiguous" in b.output
      test "3. control: the same module builds and runs with the define unset":
        let b = build(Cell(program: "faststreams_whole", value: ""))
        checkpoint b.output
        check b.ok and b.ran
        check b.output.strip == "faststreams whole: built"
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  type Fault = object
    name: string
    cells: seq[Cell]
    mustFail: seq[string] ## the tests the fault must break
    mustPass: seq[string] ## tests that show the faulty run did run its cases

  proc cell(program, value: string): Cell = Cell(program: program, value: value)
  let faultRuns = [
    Fault(name: "export_faststreams",
          cells: @[cell("asyncdispatch_alone", "chronos"),
                   cell("chronos_alone", "asyncdispatch"),
                   cell("blocking_alone", "chronos"),
                   cell("asyncdispatch_alone", "asyncdispatch"),
                   cell("chronos_alone", "chronos")],
          mustFail: @[cell("asyncdispatch_alone", "chronos").testName,
                      cell("chronos_alone", "asyncdispatch").testName,
                      cell("blocking_alone", "chronos").testName],
          mustPass: @[cell("asyncdispatch_alone", "asyncdispatch").testName,
                      cell("chronos_alone", "chronos").testName,
                      sourcesClean]),
    Fault(name: "read_loop_define",
          cells: @[cell("blocking_alone", "asyncdispatch"),
                   cell("blocking_alone", "chronos"),
                   cell("blocking_alone", "none")],
          mustFail: @[cell("blocking_alone", "asyncdispatch").testName,
                      cell("blocking_alone", "chronos").testName],
          mustPass: @[cell("blocking_alone", "none").testName, sourcesClean])]

  for fault in faultRuns:
    suite "test_adapter_selection_rules: falsifying mutation " & fault.name:
      let run = runChild({selectionSwitch: fault.name,
                          cellsVar: fault.cells.mapIt(it.label).join(",")})
      test "the run with -d:faststreamsPgTestSelection=" & fault.name & " reported its tests":
        checkpoint run.report
        check run.results.len > 0
      for name in fault.mustFail:
        test "killed by " & fault.name & ": " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in fault.mustPass:
        test "still passes under " & fault.name & ": " & name:
          check run.results.getOrDefault(name, false)
