# SPDX-License-Identifier: Apache-2.0

## The verified-TLS policy: a connection string is accepted only when the
## connection it makes either never leaves the host (a Unix socket) or runs
## over TLS that verifies the server's certificate and name against a CA the
## string names (`sslmode=verify-full`). Which targets need the policy is the
## application's choice; a target opts in with
## `RotatingTarget.requireVerifiedTls` (core/rotating_target.nim), or the
## application calls `requireVerifiedTls` itself.
##
## WHY VERIFICATION. Encryption alone (`sslmode=require`) does not stop a
## peer that answers on the server's address from taking the connection: the
## authentication exchange, the queries and the rows. Only `verify-full`
## checks both the certificate's chain to the CA named by `sslrootcert` and
## that the certificate names the host dialled
## (https://www.postgresql.org/docs/17/libpq-ssl.html#LIBPQ-SSL-PROTECTION).
##
## THE CHECK. `verifiedTlsProblem` looks at a connection string before
## anything is sent. It accepts a string whose connection stays on Unix
## sockets, so that nothing crosses a network, and a string that sets
## `sslmode=verify-full` together with an `sslrootcert` naming a CA file;
## for anything else it says what is wrong. Both TLS keywords have to be
## written in the string: a value that only an environment variable such as
## PGSSLMODE supplies is not a choice the application made.
##
## WHAT LIBPQ FILLS IN WHEN IT CONNECTS. `PQconninfoParse` reports only the
## keywords the string itself sets, but when libpq connects it takes every
## keyword the string leaves out from a service file or from the environment
## (https://www.postgresql.org/docs/17/libpq-pgservice.html,
## https://www.postgresql.org/docs/17/libpq-envars.html). The check therefore
## judges the parameters libpq will really use, and refuses whatever it
## cannot pin down:
## * a service, whether the string names one (`service=`, or libpq 18's
##   `servicefile=`) or PGSERVICE or PGSERVICEFILE is set: the service file
##   may provide the host, the address and the TLS keywords, and this module
##   does not read it;
## * the host and the address: when the string sets neither, PGHOST and
##   PGHOSTADDR decide, and each is judged separately (PGHOSTADDR alone turns
##   a string that names only a socket directory into a TCP connection);
## * the TLS keywords: `sslmode` and `sslrootcert` are taken from the string
##   only, so PGSSLMODE and PGSSLROOTCERT never count; `sslrootcert=system` (the
##   system's public CA store,
##   https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-CONNECT-SSLROOTCERT)
##   is refused, since the policy is to trust a CA the application names;
##   and PGSSLNEGOTIATION, which libpq 17 reads
##   (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-CONNECT-SSLNEGOTIATION)
##   and which a string for libpq 16 cannot pin (it has no such keyword), is
##   refused unless it is `postgres`, libpq's default.
##
## A REFUSAL is a connection that could not be made: a `PgConnectionError`
## with SQLSTATE 08001 (core/types.nim), whose message begins "refused before
## connecting: " (`RefusedBeforeConnecting`) and goes on to say what is
## wrong. Nothing was sent.
##
## WHAT A REFUSAL QUOTES. A refusal says what is wrong without quoting the
## string's secrets: besides the names of keywords and environment
## variables, it quotes only the value of `sslmode` and that of
## PGSSLNEGOTIATION. A string libpq cannot parse is refused as "the
## connection string could not be parsed", without libpq's message about
## it, which can quote the string, the password included (for some mistakes
## in a URI it quotes the whole of it); the library's connection errors
## leave that message out for the same reason (private/conninfo.nim). The
## string may be a credential the pool re-resolved (core/rotating_target.nim),
## and the refusal may reach a log: a warm pool's refill writes it to
## standard error, and a pool whose self-test it fails repeats it in every
## refusal of `acquire` (core/pool.nim).
##
## TEST BUILDS (private/test_switches.nim) read
## `FASTSTREAMS_PG_TEST_VERIFIED_TLS`, the faults
## tests/unit/t_verified_tls_policy.nim must catch: `skip` skips the guard,
## `ignore_env` judges the string without the environment, and
## `libpq_message` adds libpq's message to the refusal of a string it cannot
## parse, which tests/integration/t_credential_reresolution.nim must catch
## too. core/selftest.nim reads `selftest_uncaught` (the refusal escapes a pool's
## self-test), which tests/integration/t_credential_reresolution.nim must
## catch. And `FASTSTREAMS_PG_TEST_ERRORS=outside` raises the refusal as an
## error that does not derive from `PgError`, which
## tests/conformance/t_error_kinds.nim must catch.

import std/[os, strutils]
import ../private/libpq
import ./types
when defined(faststreamsPgTestSwitches):
  import ../private/test_switches

const
  VerifiedSslMode* = "verify-full"
    ## The only `sslmode` a connection under the policy may carry.
  RefusedBeforeConnecting* = "refused before connecting: "
    ## How the message of every refusal of `requireVerifiedTls` begins.

proc quoteConnValue*(v: string): string =
  ## A libpq connection-string value, quoted
  ## (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-CONNSTRING-KEYWORD-VALUE).
  "'" & v.replace("\\", "\\\\").replace("'", "\\'") & "'"

proc parseConnInfo*(conninfo: string): seq[(string, string)] =
  ## The keyword/value pairs a connection string sets, as libpq's own parser
  ## reads them, in either the keyword/value or the URI form; nothing is
  ## connected. Raises `PgConnectionError` (08001) when libpq cannot parse
  ## the string, with a message that holds no part of it (module header).
  var err: cstring = nil
  let opts = PQconninfoParse(conninfo.cstring, addr err)
  if opts == nil:
    # libpq returns no message only when it ran out of memory
    # (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-PQCONNINFOPARSE).
    # Its message about a string it cannot parse is not read: it can quote
    # the string, the password included (module header).
    var reason = "the connection string could not be parsed"
    if err == nil:
      reason.add ": libpq ran out of memory"
    else:
      var detail = " (libpq's message about it is not shown, since it can " &
                   "quote the string, the password included)"
      when defined(faststreamsPgTestSwitches):
        # The fault `libpq_message`: the refusal quotes libpq's message.
        if switchValue(verifiedTlsSwitch) == "libpq_message":
          detail = ": " & ($err).strip
      reason.add detail
      PQfreemem(err)
    raise connectionError(reason, "08001")
  defer: PQconninfoFree(opts)
  var i = 0
  while opts[i].keyword != nil:
    if opts[i].val != nil:
      result.add ($opts[i].keyword, $opts[i].val)
    inc i

proc valueOf(opts: seq[(string, string)]; key: string): string =
  for (k, v) in opts:
    if k == key: return v

proc socketOnly(host, hostaddr: string): bool =
  ## True when every host names a Unix-socket directory (or an abstract
  ## socket, `@…`) and no `hostaddr` redirects the connection to a network
  ## address. An empty host means libpq's default, its compiled-in socket
  ## directory.
  if hostaddr.len > 0: return false
  for h in host.split(','):
    let x = h.strip
    if x.len > 0 and not (x.startsWith("/") or x.startsWith("@")): return false
  true

proc environment(name: string): string =
  ## What libpq would read from the environment variable `name`.
  when defined(faststreamsPgTestSwitches):
    # The fault `ignore_env`: the string judged as if the environment were
    # empty.
    if switchValue(verifiedTlsSwitch) == "ignore_env": return ""
  getEnv(name)

proc verifiedTlsProblem*(conninfo: string): string =
  ## Returns "" when the connection stays on Unix sockets, or uses TLS that
  ## checks the server's certificate and name against a CA named in the
  ## string (module header); otherwise the reason it is refused.
  let opts = try: parseConnInfo(conninfo)
             except PgConnectionError as e: return e.msg
  # A service: libpq reads its file only when it connects, out of sight here.
  for k in ["service", "servicefile"]:
    if opts.valueOf(k).len > 0:
      return "a connection that requires verified TLS names its parameters in the string " &
             "itself; this one names a service (" & k &
             "=), whose file libpq reads only when it connects"
  for v in ["PGSERVICE", "PGSERVICEFILE"]:
    if environment(v).len > 0:
      return v & " is set: a service file would supply what the connection string leaves unset"
  # The host and the address libpq will use: the environment supplies each
  # one the string leaves out.
  let host = (let h = opts.valueOf("host"); if h.len > 0: h else: environment("PGHOST"))
  let hostaddr = (let a = opts.valueOf("hostaddr"); if a.len >
      0: a else: environment("PGHOSTADDR"))
  if socketOnly(host, hostaddr): return ""
  let mode = opts.valueOf("sslmode")
  if mode != VerifiedSslMode:
    return "a connection that requires verified TLS must verify the server's certificate " &
           "and name (sslmode=" & VerifiedSslMode & "); this one has sslmode=" &
           (if mode.len > 0: mode else: "(unset)")
  let root = opts.valueOf("sslrootcert")
  if root.len == 0:
    return "a connection that requires verified TLS names the CA the server's certificate " &
           "is verified against (sslrootcert); this one names none"
  if root == "system":
    return "a connection that requires verified TLS names its own CA, not the system's " &
           "public store (sslrootcert=system)"
  let neg = environment("PGSSLNEGOTIATION")
  if neg.len > 0 and neg != "postgres":
    return "PGSSLNEGOTIATION=" & neg & " is set, which the connection string cannot pin"
  ""

proc requireVerifiedTls*(conninfo: string) =
  ## Raises `PgConnectionError` (08001), naming why, when
  ## `verifiedTlsProblem` refuses the connection string (module header, A
  ## REFUSAL).
  when defined(faststreamsPgTestSwitches):
    if switchValue(verifiedTlsSwitch) == "skip": return # the guard skipped
  let p = verifiedTlsProblem(conninfo)
  if p.len > 0:
    when defined(faststreamsPgTestSwitches):
      # The fault `outside` (private/test_switches.nim) raises an error that
      # does not derive from `PgError` instead.
      raiseOutsideOnFault(RefusedBeforeConnecting & p)
    raise connectionError(RefusedBeforeConnecting & p, "08001")
