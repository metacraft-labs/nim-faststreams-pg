# SPDX-License-Identifier: Apache-2.0

## Loopback TCP ports for the servers the harness starts.
##
## A port is chosen at random from a range below the operating systems'
## ephemeral ranges (Linux hands out 32768-60999 by default, macOS
## 49152-65535), so a port the kernel assigned to some outgoing connection is
## never picked, and it is used only when binding 127.0.0.1 to it succeeds.
## Nothing reserves the port between that check and the server binding it, so
## a server that finds its port taken is started again on another one (the
## callers in postgres.nim and pgbouncer.nim do that).
##
## `FASTSTREAMS_PG_TEST_PORTS=<low>-<high>` replaces the default range.

import std/[nativesockets, net, os, random, strutils]

type PortError* = object of CatchableError

const defaultRange = (low: 20000, high: 32767)

var rng = initRand()
  ## Seeded from the clock, so concurrent runs do not walk the same sequence.

proc portRange(): tuple[low, high: int] =
  let spec = getEnv("FASTSTREAMS_PG_TEST_PORTS")
  if spec.len == 0:
    return defaultRange
  let parts = spec.split('-')
  try:
    if parts.len == 2:
      result = (low: parseInt(parts[0].strip), high: parseInt(parts[1].strip))
      if result.low >= 1024 and result.low <= result.high and
          result.high <= 65535:
        return result
  except ValueError:
    discard
  raise newException(PortError, "FASTSTREAMS_PG_TEST_PORTS must be " &
    "<low>-<high> within 1024-65535, not " & spec)

proc portIsFree*(port: int): bool =
  ## Whether a server could listen on 127.0.0.1:`port` right now: nothing
  ## else listens there (on that address or on every address).
  ##
  ## The probe binds with `SO_REUSEADDR`, as PostgreSQL and PgBouncer bind
  ## their own listening sockets. Without it, a connection that a stopped
  ## server closed, still in TIME_WAIT on the server's port, would make the
  ## port look taken although any server could listen on it again.
  ## https://man7.org/linux/man-pages/man7/socket.7.html (SO_REUSEADDR)
  let sock = newSocket(AF_INET, SOCK_STREAM, IPPROTO_TCP, buffered = false)
  defer:
    sock.close()
  try:
    sock.setSockOpt(OptReuseAddr, true)
    sock.bindAddr(Port(port), "127.0.0.1")
    true
  except OSError:
    false

proc pickPort*(avoid: openArray[int] = []): int =
  ## A port that is free now and not in `avoid` (the ports this run already
  ## handed out).
  let r = portRange()
  for attempt in 1 .. 500:
    let port = rng.rand(r.low .. r.high)
    if port notin avoid and portIsFree(port):
      return port
  raise newException(PortError, "no free loopback port in " & $r.low & "-" &
    $r.high & " after 500 tries")
