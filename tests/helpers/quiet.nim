# SPDX-License-Identifier: Apache-2.0

## Whether the host was quiet while a test observed a time: the condition
## under which a test asserts a timing bound. On a busy host a timer fires
## late for reasons that have nothing to do with the code under test, so a
## bound checked there would fail by accident or be loosened until it can
## no longer fail. Neither is acceptable: a test asserts its bound only over
## a quiet window and reports it NOT MEASURED otherwise.
##
## The measure is the lateness of the test's own event loop: a meter re-arms
## a short `sleepAsync` for as long as it runs and records how late each one
## completed. That is exactly what delays the timers and readiness callbacks
## a timing test observes, whatever the cause (other processes, memory
## pressure, a slow virtual machine). A window is quiet when no tick came
## more than `maxLateMs` late.
##
## A window ends when the meter stops (`stop`). The tick the meter has in
## flight then fires later, perhaps much later, while something else runs,
## and its lateness belongs to that, not to the window: a stopped meter
## drops it. (tests/t_quiet_meter.nim shows it, and that the fault
## `FASTSTREAMS_PG_TEST_QUIET=record_after_stop`, which records it, is
## caught.)
##
## Stand-ins: none; the meter observes the real loop.

import std/[asyncdispatch, monotimes, os, strutils, times]

const quietSwitch* = "FASTSTREAMS_PG_TEST_QUIET"
  ## The helper's own test switch: `record_after_stop` records the tick in
  ## flight when the meter stopped, as the meter once did.

type LagMeter* = ref object
  periodMs: int
  running: bool
  ticks*: int       ## timer completions observed
  maxLateMs*: float ## the latest of them, in milliseconds past its due time

proc tick(m: LagMeter) {.async.} =
  while m.running:
    let due = getMonoTime() + initDuration(milliseconds = m.periodMs)
    await sleepAsync(m.periodMs)
    if not m.running and getEnv(quietSwitch) != "record_after_stop":
      break # stopped while this tick was in flight (module header)
    let late = float((getMonoTime() - due).inMicroseconds) / 1000.0
    m.maxLateMs = max(m.maxLateMs, late)
    inc m.ticks

proc startLagMeter*(periodMs = 10): LagMeter =
  ## Starts measuring on the calling thread's dispatcher; the loop must run
  ## (`poll`, `waitFor`) for the meter to tick.
  result = LagMeter(periodMs: periodMs, running: true)
  asyncCheck result.tick()

proc stop*(m: LagMeter) =
  m.running = false

proc quiet*(m: LagMeter; maxLateMs = 100.0): bool =
  ## The window was quiet: the meter ticked, and never more than `maxLateMs`
  ## late.
  m.ticks > 0 and m.maxLateMs <= maxLateMs

proc describe*(m: LagMeter): string =
  $m.ticks & " ticks of the loop's timer, the latest " &
    formatFloat(m.maxLateMs, ffDecimal, 1) & " ms late"
