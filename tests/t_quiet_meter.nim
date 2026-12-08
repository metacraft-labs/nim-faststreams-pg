# SPDX-License-Identifier: Apache-2.0

## test_lag_meter_measures_its_own_window: the quiet-host meter
## (tests/helpers/quiet.nim), which decides whether a timing bound is
## asserted, measures only the window it ran over. When it stops, the tick
## it has in flight fires later, while something else runs; that tick's
## lateness is not the window's, and a stopped meter drops it.
##
## 1. A meter runs over 100 ms of an idle loop and is stopped, its tick in
##    flight. The loop is then blocked for 300 ms, as a test that runs
##    something else would block it, and run again until that tick has
##    fired, 300 ms late: the meter's count of ticks and its latest lateness
##    are what they were when it stopped.
## 2. CONTROL: a meter that is not stopped, run the same way, records that
##    lateness, so the blocked loop does make the tick late, and the window
##    of case 1 did see ticks.
##
## Falsifying mutation: `FASTSTREAMS_PG_TEST_QUIET=record_after_stop` (the
## helper's own switch) records the tick in flight after `stop`, as the
## meter once did. This program runs itself again with it, in a child
## process, and asserts that case 1 fails there while case 2 passes.
##
## Stand-ins: none; the meter observes the real loop, which the test blocks
## with a plain sleep of its thread.

import std/[asyncdispatch, exitprocs, os, tables, unittest]
import ./helpers/[faults, quiet]

const
  BlockedMs = 300
  stoppedDrops = "1. a stopped meter drops the tick it had in flight"
  runningRecords = "2. control: a running meter records the tick the blocked loop made late"

recordResultsIfChild()

suite "test_lag_meter_measures_its_own_window":
  test stoppedDrops:
    let m = startLagMeter(periodMs = 10)
    waitFor sleepAsync(100)
    let ticks = m.ticks
    let late = m.maxLateMs
    m.stop() # its next tick is in flight
    sleep(BlockedMs) # the loop is blocked: that tick comes due meanwhile
    waitFor sleepAsync(50) # the loop runs: the tick fires, late
    echo "    stopped meter: ", m.describe
    check ticks > 0
    check m.ticks == ticks
    check m.maxLateMs == late

  test runningRecords:
    let m = startLagMeter(periodMs = 10)
    waitFor sleepAsync(100)
    sleep(BlockedMs)
    waitFor sleepAsync(50)
    m.stop()
    echo "    running meter: ", m.describe
    check m.maxLateMs >= float(BlockedMs) - 50.0

if not isChild():
  suite "test_lag_meter_measures_its_own_window: falsifying mutation record_after_stop":
    let run = runChild({quietSwitch: "record_after_stop"})
    test "the run with FASTSTREAMS_PG_TEST_QUIET=record_after_stop reported its tests":
      checkpoint run.report
      check run.results.len > 0
    test "killed by record_after_stop: " & stoppedDrops:
      check run.results.hasKey(stoppedDrops)
      check not run.results.getOrDefault(stoppedDrops, true)
    test "still passes under record_after_stop: " & runningRecords:
      check run.results.getOrDefault(runningRecords, false)
