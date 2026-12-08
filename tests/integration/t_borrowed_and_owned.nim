# SPDX-License-Identifier: Apache-2.0

## test_borrowed_views_poisoned_after_callback: a borrowed row is a view into
## libpq's result that dies with its callback, and an owned result is a copy
## that survives any number of awaits.
##
## Scenarios, on PostgreSQL 16 and 17, each directly (`session` profile) and
## through PgBouncer in transaction pooling with prepared-statement tracking
## (`txPrepared`, the harness's `tx256` instance):
## - `forEachRow` hands each of 40 rows to its callback as a borrowed view
##   into libpq's result buffer. Inside the callback the view holds the row's
##   exact bytes, and `toString` and `copyBytes` make owned copies of them.
## - The view is valid only during the callback. This program is built with
##   `-d:pgPoisonBorrowed` (t_borrowed_and_owned.nims), in which the library
##   overwrites a row's bytes when its callback returns, before libpq frees
##   them, and then calls a hook. The hook finds the bytes at the view's
##   address overwritten, while the copies taken in the callback are intact:
##   the view aliased libpq's buffer, and a view kept past its callback would
##   read garbage.
## - A 1 MiB value, far more than one read from the socket holds, arrives
##   whole as one view, and `streamColumnTo` writes it into a faststreams
##   memory output byte for byte.
## - `query` returns owned rows before its future completes: its values stay
##   intact across 20 rounds of other statements on the same connection and
##   on another one, with awaits between them, and none of them lies inside
##   a buffer the library released meanwhile.
##
## Vacuity guard: the poisoning hook ran once for every row, and the view's
## address equals the address of the value in libpq's buffer that the hook
## reports, so a view that was secretly a copy cannot pass. The owned check
## asserts that buffers were released during the rounds.
##
## Falsifying mutation: with `FASTSTREAMS_PG_TEST_BORROWED=copy` the library
## hands the callback a copy of the row instead of a view. The program runs
## itself again under that fault and asserts that the aliasing tests fail
## there, while the tests of what the callback sees still pass, which shows
## that the faulty run did run its cases.
##
## Stand-ins: none. Real PostgreSQL 16 and 17 servers and a real PgBouncer.

when not defined(pgPoisonBorrowed):
  {.error: "t_borrowed_and_owned needs -d:pgPoisonBorrowed, which " &
    "t_borrowed_and_owned.nims sets".}

import std/[asyncdispatch, exitprocs, options, strutils, tables, unittest]
import faststreams/outputs
import faststreams_pg/asyncdispatch
import faststreams_pg/private/test_switches
import ../harness, ../helpers/faults

type
  BorrowedRun = object
    rows: int64      ## the row count forEachRow returned
    insideExact: int ## rows whose view held the exact bytes in the callback
    copiesIntact: int ## rows whose toString and copyBytes copies were exact afterwards
    hookRuns: int    ## times the poisoning hook ran
    aliased: int     ## rows whose view pointed at the value the hook released
    overwritten: int ## of those, rows whose bytes were zero in the hook

  OversizedRun = object
    viewLen: int
    lastByte: byte
    streamed: string

  OwnedRun = object
    rows: int
    intact: bool
    released: int ## buffers the library released during the rounds
    inside: int   ## owned values inside one of them

const
  rowCount = 40
  bigValueLen = 1_048_576

proc expected(i: int): string =
  "row-" & $i & "-" & repeat(chr(ord('a') + i mod 26), i * 7)

proc sameBytes(v: openArray[byte]; want: string): bool =
  ## Whether a view holds exactly the bytes of `want`. The view is read here
  ## and never stored.
  if v.len != want.len: return false
  for k in 0 ..< want.len:
    if v[k] != byte(want[k]): return false
  true

proc lastOf(v: openArray[byte]): byte = v[v.len - 1]

proc borrowedRun(c: PgConnection): Future[BorrowedRun] {.async.} =
  var r: BorrowedRun
  var copies: seq[string]
  var byteCopies: seq[seq[byte]]
  var lastAddress: pointer = nil
  # The hook runs when a row's callback has returned, after the library
  # overwrote the row and before libpq frees it: what it reads is still the
  # result's memory.
  borrowedReleaseHook = proc (values: seq[(pointer, int)]) =
    inc r.hookRuns
    let (p, len) = values[0]
    if p == lastAddress and len == copies[^1].len:
      inc r.aliased
      var zero = true
      for k in 0 ..< len:
        if cast[ptr UncheckedArray[byte]](p)[k] != 0: zero = false
      if zero: inc r.overwritten
  try:
    r.rows = await c.forEachRow(statement(
        "SELECT 'row-' || g || '-' || repeat(chr(97 + g % 26), g * 7) " &
        "FROM generate_series(1, " & $rowCount & ") g"), [],
      proc (row: PgRowBorrowed) =
      let i = copies.len + 1
      if sameBytes(row.getStringView(0), expected(i)): inc r.insideExact
      copies.add row.toString(0)
      byteCopies.add row.copyBytes(0)
      lastAddress = row.rawValue(0))
  finally:
    borrowedReleaseHook = nil
  for i, copy in copies:
    if copy == expected(i + 1) and sameBytes(byteCopies[i], expected(i + 1)):
      inc r.copiesIntact
  return r

proc oversized(c: PgConnection): Future[OversizedRun] {.async.} =
  var r: OversizedRun
  let output = memoryOutput()
  let stream: OutputStream = output
  discard await c.forEachRow(statement(
      "SELECT repeat('x', " & $(bigValueLen - 1) & ") || 'z'"), [],
    proc (row: PgRowBorrowed) =
    r.viewLen = row.byteLen(0)
    r.lastByte = lastOf(row.getStringView(0))
    row.streamColumnTo(0, stream))
  r.streamed = stream.getOutput(string)
  return r

proc ownedAcrossAwaits(a, b: PgConnection): Future[OwnedRun] {.async.} =
  var r: OwnedRun
  var released: seq[(pointer, int)] = @[]
  var owned = await a.query(statement(
      "SELECT g, 'owned-' || g || '-' || repeat('v', g) " &
      "FROM generate_series(1, 200) g"))
  borrowedReleaseHook = proc (values: seq[(pointer, int)]) =
    released.add values
  try:
    # Statements on both connections, with many awaits in between.
    for round in 1 .. 20:
      let other = a.query(statement("SELECT 'noise-' || g || '-' || " &
                                    "repeat('n', 500) FROM generate_series(1, 50) g"))
      let third = b.forEachRow(statement(
          "SELECT repeat('w', 4000) FROM generate_series(1, 20)"), [],
          proc (row: PgRowBorrowed) = discard row.toString(0))
      discard await other
      discard await third
      await sleepAsync(0)
  finally:
    borrowedReleaseHook = nil
  r.rows = owned.rows.len
  r.intact = owned.rows.len == 200
  for i, row in owned.rows:
    if row.values[0].get != $(i + 1) or
        row.values[1].get != "owned-" & $(i + 1) & "-" & repeat('v', i + 1):
      r.intact = false
  r.released = released.len
  # The address of each value where the result stores it (`get` of a `var`
  # Option is the stored string itself, not a copy).
  for row in owned.rows.mitems:
    for v in row.values.mitems:
      if v.isSome and v.get.len > 0:
        let start = cast[uint](addr v.get[0])
        for (p, n) in released:
          if start >= cast[uint](p) and start < cast[uint](p) + uint(n):
            inc r.inside
  return r

type Target = tuple[label: string; conninfo: string; profile: PoolProfile]

proc targets(h: Harness): seq[Target] =
  let bouncer = h.bouncer("tx256")
  for c in h.clusters:
    result.add ("PostgreSQL " & $c.major & " directly (session)",
                h.target(c, tcp), session)
    result.add ("PostgreSQL " & $c.major & " through PgBouncer (txPrepared)",
                h.target(bouncer, poolDatabase(c.major), tcp), txPrepared)

# The tests a faulty run must fail, and the ones it must still pass.
proc aliasingTests(label: string): seq[string] =
  @[label & ": every view points at the value in libpq's buffer",
    label & ": that buffer was overwritten when the callback returned"]

proc insideTests(label: string): seq[string] =
  @[label & ": inside the callback every view holds its row's exact bytes",
    label & ": the poisoning hook ran once for every row"]

recordResultsIfChild()

var cfg = defaultConfig()
cfg.bouncers = @[standardBouncers[0]] # tx256
var h = startHarness(cfg)
let labels = block:
  var ls: seq[string]
  for t in h.targets: ls.add t.label
  ls
try:
  suite "test_borrowed_views_poisoned_after_callback":
    for t in h.targets:
      var b: BorrowedRun
      var o: OversizedRun
      var w: OwnedRun
      var failure = ""
      try:
        let c1 = waitFor connectPg(t.conninfo, t.profile)
        let c2 = waitFor connectPg(t.conninfo, t.profile)
        try:
          b = waitFor borrowedRun(c1)
          o = waitFor oversized(c1)
          w = waitFor ownedAcrossAwaits(c1, c2)
        finally:
          c1.close()
          c2.close()
      except CatchableError as e:
        failure = e.msg
      let label = t.label

      test label & ": the scenarios ran":
        checkpoint failure
        check failure == ""
      test label & ": inside the callback every view holds its row's exact bytes":
        check b.rows == rowCount
        check b.insideExact == rowCount
      test label & ": the poisoning hook ran once for every row":
        check b.hookRuns == rowCount
      test label & ": every view points at the value in libpq's buffer":
        check b.aliased == rowCount
      test label & ": that buffer was overwritten when the callback returned":
        check b.overwritten == rowCount
      test label & ": the copies taken in the callback are intact after it":
        check b.copiesIntact == rowCount
      test label & ": a 1 MiB value arrives whole as one view":
        check o.viewLen == bigValueLen
        check o.lastByte == byte('z')
      test label & ": streamColumnTo writes it into a faststreams output":
        check o.streamed.len == bigValueLen
        check o.streamed.count('x') == bigValueLen - 1
        check o.streamed.endsWith('z')
      test label & ": an owned result is intact after 20 rounds on both connections":
        check w.rows == 200
        check w.intact
      test label & ": no owned value lies inside a buffer the library released":
        check w.released > 0
        check w.inside == 0
finally:
  h.stop(printLogs = getProgramResult() != 0)

if not isChild():
  suite "test_borrowed_views_poisoned_after_callback: falsifying mutation":
    let run = runChild({borrowedSwitch: "copy"})
    test "the run with FASTSTREAMS_PG_TEST_BORROWED=copy reported its tests":
      checkpoint run.report
      check run.results.len > 0
    for label in labels:
      for name in aliasingTests(label):
        test "killed by the copy: " & name:
          check run.results.hasKey(name)
          check not run.results.getOrDefault(name, true)
      for name in insideTests(label):
        test "still passes under the copy: " & name:
          check run.results.getOrDefault(name, false)
