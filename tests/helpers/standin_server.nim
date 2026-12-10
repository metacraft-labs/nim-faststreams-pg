# SPDX-License-Identifier: Apache-2.0

## A TCP server that stands in for PostgreSQL where a test needs one that
## misbehaves on cue: one that never answers, or one that refuses every
## connection but one. It runs on a thread of its own, so that it serves
## while the test's own thread is blocked, as the blocking facade's calls
## block it (src/faststreams_pg/blocking.nim).
##
## - `silent`: accepts each connection and never answers it; it closes it
##   `holdMs` after accepting it, so that a client that waits without a
##   deadline is let go in the end, with a connection error of libpq's own.
## - `refusing`: accepts each connection and closes it at once, which fails
##   libpq's handshake. The connection numbered `trustOn` (counting from 1;
##   0 for none) is instead answered as a PostgreSQL server that trusts
##   every client answers a startup message (AuthenticationOk,
##   ParameterStatus, BackendKeyData, ReadyForQuery;
##   https://www.postgresql.org/docs/17/protocol-flow.html#PROTOCOL-FLOW-START-UP),
##   so that libpq's handshake succeeds, and is kept open until the server
##   stops. Nothing after the handshake is simulated.
## - `stalling`: answers every connection's startup message as `refusing`
##   answers its chosen one, and then never reads from it again, so that a
##   client that writes more than the sockets' buffers hold waits to write
##   for as long as the test needs; its receive buffer is set small
##   (`receiveBuffer`). `hangUp` then shuts the server's side of
##   each such connection for writing: the client reads the end of the
##   stream, as from a server that dropped the connection, while its own
##   writes still find no room. Nothing after the handshake is simulated.
## - `startingUp`: reads each connection's startup message and, `holdMs`
##   after accepting it, answers it as a PostgreSQL server that is still
##   starting answers every client, with an ErrorResponse of SQLSTATE 57P03
##   (`cannot_connect_now`,
##   https://www.postgresql.org/docs/17/errcodes-appendix.html), and closes
##   it. libpq takes that answer as a reason to try the next host of a
##   target that lists several (fe-connect.c, `PQconnectPoll`, in the
##   CONNECTION_AWAITING_RESPONSE state), on a new socket, which is what a
##   test of that needs.
##
## Clients must connect without TLS and GSS encryption (`sslmode=disable
## gssencmode=disable`), so that each attempt is one TCP connection that
## begins with a startup message. `accepts` counts the connections
## accepted, and `peerClosed` those of them the client closed while the
## server still held them open (not counted for `stalling`, which never
## reads).
##
## Stand-ins: this module is one; each test that uses it says why in its
## header comment.

import std/[atomics, monotimes, nativesockets, net, posix, times]

type
  StandInMode* = enum
    silent
    refusing
    stalling
    startingUp

  Shared = object
    accepts: Atomic[int]
    peerClosed: Atomic[int]
    stop: Atomic[bool]
    hangUp: Atomic[bool] ## `stalling`: shut the stalled connections for writing

  ServeArgs = object
    listener: SocketHandle
    mode: StandInMode
    holdMs: int
    trustOn: int
    shared: ptr Shared

  StandInServer* = ref object
    port*: int          ## the loopback port it listens on
    receiveBuffer*: int ## `stalling`: the receive buffer of each connection
                        ## (SO_RCVBUF), set small; 0 for the other modes
    listener: Socket
    shared: ptr Shared
    thread: Thread[ServeArgs]

proc be32(x: int): string =
  ## `x` as a four-byte big-endian integer, the protocol's Int32.
  result = newString(4)
  for i in 0 .. 3: result[i] = char((x shr (8 * (3 - i))) and 0xff)

proc message(kind: char; body: string): string =
  ## A backend message: its type byte, then its length (which counts itself)
  ## and its body.
  kind & be32(4 + body.len) & body

proc readExactly(fd: SocketHandle; n: int): string =
  ## Reads `n` bytes from `fd`; fewer when the client closes first.
  result = newString(n)
  var got = 0
  while got < n:
    let r = posix.recv(fd, addr result[got], n - got, 0)
    if r <= 0: break
    got += r
  result.setLen(got)

proc trustHandshake(fd: SocketHandle) =
  ## Reads the client's startup message and replies like a server that
  ## trusts every client (module header).
  let lenBytes = readExactly(fd, 4)
  if lenBytes.len < 4: return
  var n = 0
  for ch in lenBytes: n = (n shl 8) or ord(ch)
  discard readExactly(fd, n - 4)
  let reply = message('R', be32(0)) &
              message('S', "server_version\x0016.0\x00") &
              message('K', be32(4242) & be32(1)) &
              message('Z', "I")
  discard posix.send(fd, unsafeAddr reply[0], reply.len, 0)

proc startingUpAnswer(fd: SocketHandle) =
  ## Reads the client's startup message and refuses it as a server that is
  ## still starting (module header, `startingUp`).
  let lenBytes = readExactly(fd, 4)
  if lenBytes.len < 4: return
  var n = 0
  for ch in lenBytes: n = (n shl 8) or ord(ch)
  discard readExactly(fd, n - 4)
  # ErrorResponse fields: S severity, V severity (not localized), C code,
  # M message, then a terminating zero byte
  # (https://www.postgresql.org/docs/17/protocol-error-fields.html).
  let reply = message('E', "SFATAL\x00VFATAL\x00C57P03\x00" &
                           "Mthe database system is starting up\x00\x00")
  discard posix.send(fd, unsafeAddr reply[0], reply.len, 0)

proc serve(a: ServeArgs) {.thread.} =
  var held: seq[(SocketHandle, MonoTime)] # open connections, and when to close each
  var stalled: seq[SocketHandle] # `stalling`: connections never read again
  var starting: seq[(SocketHandle, MonoTime)] # `startingUp`: each, and when to answer it
  var hungUp = false # `stalling`: they have been shut for writing
  var pfds: seq[TPollfd]
  var buffer: array[512, char]
  while not a.shared.stop.load:
    if not hungUp and a.shared.hangUp.load:
      hungUp = true
      for c in stalled: discard posix.shutdown(c, SHUT_WR)
    # The listener first, then each connection held open, whose client may
    # close it or send more (a startup message, which is read and ignored).
    pfds.setLen(0)
    pfds.add TPollfd(fd: cint(a.listener), events: POLLIN)
    for (c, _) in held: pfds.add TPollfd(fd: cint(c), events: POLLIN)
    let n = posix.poll(addr pfds[0], Tnfds(pfds.len), cint(20))
    let now = getMonoTime()
    var closing: seq[SocketHandle]
    if n > 0:
      for k in 1 ..< pfds.len:
        if pfds[k].revents == 0: continue
        let c = SocketHandle(pfds[k].fd)
        if posix.recv(c, addr buffer[0], buffer.len, 0) <= 0:
          discard a.shared.peerClosed.fetchAdd(1)
          closing.add c
    var j = 0
    while j < starting.len:
      if starting[j][1] <= now:
        startingUpAnswer(starting[j][0])
        discard posix.close(cint(starting[j][0]))
        starting.del(j)
      else:
        inc j
    var i = 0
    while i < held.len:
      if held[i][0] in closing or held[i][1] <= now:
        discard posix.close(cint(held[i][0]))
        held.del(i)
      else:
        inc i
    if n <= 0 or (pfds[0].revents and POLLIN) == 0: continue
    let c = posix.accept(a.listener, nil, nil)
    if c == osInvalidSocket: continue
    let k = a.shared.accepts.fetchAdd(1) + 1
    case a.mode
    of silent:
      held.add (c, now + initDuration(milliseconds = a.holdMs))
    of refusing:
      if k == a.trustOn:
        trustHandshake(c)
        held.add (c, now + initDuration(days = 1))
      else:
        discard posix.close(cint(c))
    of stalling:
      trustHandshake(c)
      stalled.add c
    of startingUp:
      starting.add (c, now + initDuration(milliseconds = a.holdMs))
  for (c, _) in held: discard posix.close(cint(c))
  for (c, _) in starting: discard posix.close(cint(c))
  for c in stalled: discard posix.close(cint(c))

proc startStandIn*(mode: StandInMode; holdMs = 3000;
                   trustOn = 0): StandInServer =
  ## Starts a stand-in server on a loopback port of its own (module header).
  result = StandInServer(listener: newSocket())
  result.listener.setSockOpt(OptReuseAddr, true)
  if mode == stalling:
    # A small receive buffer, set before `listen` so that each accepted
    # connection inherits it, keeps what a stalled connection takes in
    # small; the kernel reports the size it actually reserved.
    let fd = result.listener.getFd
    setSockOptInt(fd, SOL_SOCKET, SO_RCVBUF, 4096)
    result.receiveBuffer = getSockOptInt(fd, SOL_SOCKET, SO_RCVBUF)
  result.listener.bindAddr(Port(0), "127.0.0.1")
  result.listener.listen()
  result.port = int(result.listener.getLocalAddr()[1])
  result.shared = cast[ptr Shared](allocShared0(sizeof(Shared)))
  createThread(result.thread, serve, ServeArgs(
      listener: result.listener.getFd, mode: mode, holdMs: holdMs,
      trustOn: trustOn, shared: result.shared))

proc accepts*(s: StandInServer): int =
  ## The connections it has accepted so far.
  s.shared.accepts.load

proc peerClosed*(s: StandInServer): int =
  ## The connections it held open that their client closed.
  s.shared.peerClosed.load

proc hangUp*(s: StandInServer) =
  ## `stalling`: shuts the server's side of each stalled connection for
  ## writing, still without reading it (module header).
  s.shared.hangUp.store(true)

proc target*(s: StandInServer): string =
  ## A connection string for it: an address, so a client opens on its loop
  ## unless asked otherwise, and no TLS or GSS encryption (module header).
  "host=127.0.0.1 port=" & $s.port &
    " dbname=app user=app sslmode=disable gssencmode=disable"

proc stop*(s: StandInServer) =
  ## Stops the server and closes every connection it holds.
  s.shared.stop.store(true)
  joinThread(s.thread)
  s.listener.close()
  deallocShared(s.shared)
