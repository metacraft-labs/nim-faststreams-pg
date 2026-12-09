# SPDX-License-Identifier: Apache-2.0

## A TCP relay between the library and a real PostgreSQL server, for the
## tests that need the network between them to misbehave on cue, or need to
## see what a connection sends first. It runs on a thread of its own, so
## that it relays while the test's own thread is blocked, as the blocking
## facade's calls block it (src/faststreams_pg/blocking.nim).
##
## Each connection a client opens to the relay is relayed to the upstream
## port on 127.0.0.1, byte for byte in both directions; the relay neither
## reads nor changes the protocol, so TLS passes through it end to end.
##
## - It records the first message each client connection sends: the
##   message's code, the four bytes after its length (`firstCode`), which
##   tells a StartupMessage (196608, protocol 3.0) from an SSLRequest
##   (80877103), a CancelRequest (80877102) and a GSSENCRequest (80877104)
##   (https://www.postgresql.org/docs/17/protocol-message-formats.html).
## - `stall` stops relaying, as a network partition would: from then on no
##   byte of a connection already open moves in either direction, and a
##   connection opened afterwards is accepted and held, never relayed. A
##   stalled connection stays stalled; `resume` relays the connections
##   opened after it.
##
## Stand-ins: this module is one; each test that uses it says why in its
## header comment.

import std/[atomics, nativesockets, net, posix]

const maxRecorded* = 64 ## the connections whose first message is recorded

type
  Shared = object
    stop: Atomic[bool]
    stalled: Atomic[bool]
    accepts: Atomic[int]
    codes: array[maxRecorded, Atomic[int64]] ## -1 until recorded

  RelayArgs = object
    listener: SocketHandle
    upstreamPort: int
    shared: ptr Shared

  Relay* = ref object
    port*: int ## the loopback port it listens on
    listener: Socket
    shared: ptr Shared
    thread: Thread[RelayArgs]

  Pipe = object
    ## One direction of a relayed connection.
    src, dst: SocketHandle
    pending: string ## read from `src`, not yet written to `dst`
    closed: bool    ## `src` reached its end, or failed

  Link = object
    ## A relayed connection: the client's side and the upstream side.
    index: int     ## its number in accept order, from 0
    client, upstream: SocketHandle
    up, down: Pipe ## client to upstream, upstream to client
    stalled: bool  ## never relayed again
    head: string   ## the first bytes the client sent, until 8 are in

proc setNonBlocking(fd: SocketHandle) =
  let flags = fcntl(cint(fd), F_GETFL, 0)
  discard fcntl(cint(fd), F_SETFL, flags or O_NONBLOCK)

proc connectUpstream(port: int): SocketHandle =
  ## A blocking connection to 127.0.0.1:`port`, then made non-blocking;
  ## `osInvalidSocket` when it cannot be made.
  let s = newSocket()
  try:
    s.connect("127.0.0.1", Port(port))
  except OSError:
    s.close()
    return osInvalidSocket
  result = s.getFd
  setNonBlocking(result)

proc record(shared: ptr Shared; link: var Link; bytes: string) =
  ## Keeps the client's first bytes until its first message's code is in.
  if link.head.len >= 8 or link.index >= maxRecorded: return
  link.head.add bytes
  if link.head.len >= 8:
    var code: int64 = 0
    for i in 4 .. 7: code = (code shl 8) or int64(ord(link.head[i]))
    shared.codes[link.index].store(code)

proc pump(shared: ptr Shared; link: var Link; pipe: var Pipe;
          readable, writable, fromClient: bool) =
  ## Moves what one direction can move without blocking.
  var buffer: array[16384, char]
  if readable and pipe.pending.len == 0 and not pipe.closed:
    let n = posix.recv(pipe.src, addr buffer[0], buffer.len, 0)
    if n > 0:
      pipe.pending = newString(n)
      copyMem(addr pipe.pending[0], addr buffer[0], n)
      if fromClient: record(shared, link, pipe.pending)
    elif n == 0 or (errno != EAGAIN and errno != EWOULDBLOCK and
        errno != EINTR):
      pipe.closed = true
      discard posix.shutdown(pipe.dst, SHUT_WR)
  if writable and pipe.pending.len > 0:
    let n = posix.send(pipe.dst, addr pipe.pending[0], pipe.pending.len,
                       MSG_NOSIGNAL)
    if n > 0:
      pipe.pending = pipe.pending[n .. ^1]
    elif errno != EAGAIN and errno != EWOULDBLOCK and errno != EINTR:
      pipe.pending = ""
      pipe.closed = true

proc relay(a: RelayArgs) {.thread.} =
  var links: seq[Link]
  var held: seq[SocketHandle] # accepted while stalled: never relayed
  var pfds: seq[TPollfd]
  while not a.shared.stop.load:
    let stalled = a.shared.stalled.load
    if stalled:
      for l in links.mitems: l.stalled = true
    # The listener first; then, for each link that relays, its two sockets,
    # watched for what each direction needs.
    pfds.setLen(0)
    pfds.add TPollfd(fd: cint(a.listener), events: POLLIN)
    var watched: seq[int] # the link of each pair of entries after the first
    for i, l in links:
      if l.stalled: continue
      var ce, ue: cshort = 0
      if l.up.pending.len == 0 and not l.up.closed: ce = ce or POLLIN
      if l.down.pending.len > 0: ce = ce or POLLOUT
      if l.down.pending.len == 0 and not l.down.closed: ue = ue or POLLIN
      if l.up.pending.len > 0: ue = ue or POLLOUT
      pfds.add TPollfd(fd: cint(l.client), events: ce)
      pfds.add TPollfd(fd: cint(l.upstream), events: ue)
      watched.add i
    let n = posix.poll(addr pfds[0], Tnfds(pfds.len), cint(10))
    if n <= 0: continue
    for k, i in watched:
      let c = pfds[1 + 2 * k].revents
      let u = pfds[2 + 2 * k].revents
      let cr = (c and (POLLIN or POLLHUP or POLLERR)) != 0
      let ur = (u and (POLLIN or POLLHUP or POLLERR)) != 0
      pump(a.shared, links[i], links[i].up, cr, (u and POLLOUT) != 0, true)
      pump(a.shared, links[i], links[i].down, ur, (c and POLLOUT) != 0, false)
    if (pfds[0].revents and POLLIN) != 0:
      let c = posix.accept(a.listener, nil, nil)
      if c != osInvalidSocket:
        let index = a.shared.accepts.fetchAdd(1)
        # The flag is read again here: `resume` may have come during the
        # poll, before the client connected.
        if a.shared.stalled.load:
          held.add c
        else:
          let u = connectUpstream(a.upstreamPort)
          if u == osInvalidSocket:
            discard posix.close(cint(c))
          else:
            setNonBlocking(c)
            links.add Link(index: index, client: c, upstream: u,
                           up: Pipe(src: c, dst: u), down: Pipe(src: u, dst: c))
  for l in links:
    discard posix.close(cint(l.client))
    discard posix.close(cint(l.upstream))
  for c in held: discard posix.close(cint(c))

proc startRelay*(upstreamPort: int): Relay =
  ## Starts a relay to 127.0.0.1:`upstreamPort` on a loopback port of its
  ## own (module header).
  result = Relay(listener: newSocket())
  result.listener.setSockOpt(OptReuseAddr, true)
  result.listener.bindAddr(Port(0), "127.0.0.1")
  result.listener.listen()
  result.port = int(result.listener.getLocalAddr()[1])
  result.shared = cast[ptr Shared](allocShared0(sizeof(Shared)))
  for i in 0 ..< maxRecorded: result.shared.codes[i].store(-1)
  createThread(result.thread, relay, RelayArgs(
      listener: result.listener.getFd, upstreamPort: upstreamPort,
      shared: result.shared))

proc stall*(r: Relay) =
  ## Stops relaying, as a partition would (module header).
  r.shared.stalled.store(true)

proc stallFlag*(r: Relay): ptr Atomic[bool] =
  ## The flag `stall` sets, for a thread of a test's own to set it with
  ## `store(true)`, while the test's thread is blocked.
  addr r.shared.stalled

proc resume*(r: Relay) =
  ## Relays the connections opened from now on; those that stalled stay
  ## stalled (module header).
  r.shared.stalled.store(false)

proc accepts*(r: Relay): int =
  ## The connections it has accepted so far.
  r.shared.accepts.load

proc firstCode*(r: Relay; index: int): int64 =
  ## The code of the first message the connection accepted `index`-th (from
  ## 0) sent: the four bytes after its length; -1 while fewer than eight
  ## bytes have come.
  if index < 0 or index >= maxRecorded: return -1
  r.shared.codes[index].load

proc stop*(r: Relay) =
  ## Stops the relay and closes every connection it holds.
  r.shared.stop.store(true)
  joinThread(r.thread)
  r.listener.close()
  deallocShared(r.shared)
