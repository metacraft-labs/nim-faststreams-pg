# SPDX-License-Identifier: Apache-2.0

## Descriptor numbers, for tests that need the next socket the process opens
## to get a number chosen in advance: a number another socket had, which
## that socket's code may still treat as its own.
##
## A process's descriptors are numbered from 0, and each new one takes the
## lowest number not open at the time: POSIX requires it of open(2)
## (https://pubs.opengroup.org/onlinepubs/9699919799/functions/open.html),
## and socket(2) gives "the lowest-numbered file descriptor not currently
## open for the process" (https://man7.org/linux/man-pages/man2/socket.2.html;
## the BSDs and macOS allocate alike). So once every free number below `n`
## is taken (`occupyBelow`), the next descriptor gets `n` when `n` is free,
## provided nothing else opens one first: the tests call it on the thread
## that opens that descriptor, with no other thread of theirs running.
##
## Stand-ins: none. The placeholders are descriptors of /dev/null.

import std/posix

proc isOpen*(fd: cint): bool =
  ## Whether `fd` is an open descriptor of this process.
  fcntl(fd, F_GETFD) != -1

proc occupyBelow*(n: cint): seq[cint] =
  ## Opens /dev/null on every free descriptor number below `n`, lowest
  ## first, and returns those descriptors, which `release` closes (module
  ## header). Raises `OSError` when /dev/null cannot be opened.
  while true:
    let fd = posix.open("/dev/null", O_RDONLY or O_CLOEXEC)
    if fd < 0:
      for placeholder in result: discard posix.close(placeholder)
      raise newException(OSError, "cannot open /dev/null")
    if fd >= n:
      discard posix.close(fd)
      return
    result.add fd

proc release*(placeholders: seq[cint]) =
  ## Closes the descriptors `occupyBelow` opened.
  for fd in placeholders: discard posix.close(fd)

proc sendBufferOf*(fd: cint): int =
  ## The size of socket `fd`'s send buffer (SO_SNDBUF), which bounds how
  ## much of what the process wrote the kernel holds for a peer that has not
  ## taken it in. Raises `OSError` when the kernel does not say.
  var size: cint = 0
  var length = SockLen(sizeof(size))
  if getsockopt(SocketHandle(fd), SOL_SOCKET, SO_SNDBUF, addr size,
                addr length) != 0:
    raise newException(OSError, "cannot read the send buffer's size")
  int(size)
