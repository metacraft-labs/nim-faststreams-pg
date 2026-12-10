# SPDX-License-Identifier: Apache-2.0

## test_verified_tls_judgement: how the verified-TLS policy
## (src/faststreams_pg/core/verified_tls.nim) judges a connection string,
## and the two helpers it is built on, called directly and without a
## server. tests/unit/t_verified_tls_policy.nim proves the policy end to end,
## through real connections; this program pins down the judgements and
## details that are not visible there.
##
## 1. `parseConnInfo` returns exactly the keywords the string sets, none of
##    libpq's other keywords, and refuses a string libpq cannot parse with a
##    `PgConnectionError` whose `sqlState` is 08001.
## 2. `quoteConnValue` quotes a value so that libpq reads it back unchanged:
##    an empty value, and values with spaces, single quotes and backslashes.
## 3. LOCAL CONNECTIONS are accepted without TLS: a string that names no
##    host at all (libpq's default socket directory), and an abstract Unix
##    socket (`host=@…`).
## 4. THE STRING WINS OVER THE ENVIRONMENT where libpq lets it: a string that
##    names a socket directory is accepted although PGHOST names a network
##    host, since libpq takes PGHOST only for a string that sets no host.
## 5. PGSSLNEGOTIATION: `postgres`, libpq's default, is accepted beside a
##    verifying string; `direct` is refused (the control).
## 6. THE TLS KEYWORDS COUNT ONLY FROM THE STRING: `verify-full` with no
##    `sslrootcert` in the string is refused although PGSSLROOTCERT names a
##    CA file, and an `sslrootcert` with no `sslmode` is refused although
##    PGSSLMODE is `verify-full`.
## 7. A REFUSAL is a `PgConnectionError` with `sqlState` 08001 whose message
##    begins "refused before connecting: " and goes on with the reason
##    `verifiedTlsProblem` gives.
##
## Every case sets the environment variables it depends on and clears every
## other one the policy reads, then restores them. Vacuity guards: each
## acceptance that depends on the environment is paired with the same
## string refused under an environment that makes it unsafe (3, 4), or with
## a string that differs only in what is judged (5, 6), so an acceptance is
## not the policy accepting everything, nor a refusal it refusing everything.
##
## Stand-ins: none. Nothing is connected; libpq parses every string.

import std/[algorithm, os, strutils, unittest]
import faststreams_pg/asyncdispatch

const policyVars = ["PGSERVICE", "PGSERVICEFILE", "PGHOST", "PGHOSTADDR",
                    "PGSSLMODE", "PGSSLROOTCERT", "PGSSLNEGOTIATION"]
  ## the environment variables the policy, or libpq for it, reads

template withEnv(vars: openArray[(string, string)]; body: untyped) =
  ## Runs `body` with `vars` set and every other variable of `policyVars`
  ## unset, then restores the environment.
  var saved: seq[(string, string, bool)]
  for k in policyVars:
    saved.add (k, getEnv(k), existsEnv(k))
    delEnv(k)
  for (k, v) in vars: putEnv(k, v)
  try:
    body
  finally:
    for (k, old, existed) in saved:
      if existed: putEnv(k, old) else: delEnv(k)

proc judged(conninfo: string; env: openArray[(string, string)] = []): string =
  ## The policy's reason for refusing `conninfo` under `env`; "" when it
  ## accepts it.
  withEnv(env):
    result = verifiedTlsProblem(conninfo)

const
  caFile = "/etc/faststreams-pg-test/ca.pem"
  verifying = "host=192.0.2.7 port=5432 dbname=appdb sslmode=verify-full " &
              "sslrootcert=" & caFile

suite "test_verified_tls_judgement":
  test "parseConnInfo: exactly the keywords the string sets":
    check sorted(parseConnInfo("host=/run/postgresql dbname=appdb")) ==
          @[("dbname", "appdb"), ("host", "/run/postgresql")]

  test "parseConnInfo: an unparsable string is a PgConnectionError (08001)":
    var state = "(not raised)"
    try:
      discard parseConnInfo("host=/run/postgresql password='unterminated")
    except PgConnectionError as e:
      state = e.sqlState
    check state == "08001"

  test "quoteConnValue: libpq reads every quoted value back unchanged":
    for value in ["", "plain", "two words", "it's", "back\\slash",
                  "all 'of' \\ them\\"]:
      checkpoint value
      check sorted(parseConnInfo("application_name=" & quoteConnValue(value) &
                                 " dbname=appdb")) ==
            @[("application_name", value), ("dbname", "appdb")]

  test "local: a string that names no host (libpq's default socket)":
    check judged("dbname=appdb user=app_user") == ""
    # vacuity: the same string, sent over TCP by PGHOST, is refused
    check judged("dbname=appdb user=app_user", [("PGHOST", "192.0.2.7")]) != ""

  test "local: an abstract Unix socket (host=@...)":
    check judged("host=@pgsock dbname=appdb") == ""
    check judged("host=pgsock dbname=appdb") != "" # vacuity: a host name

  test "the string's socket directory wins over PGHOST":
    check judged("host=/run/postgresql dbname=appdb",
                 [("PGHOST", "192.0.2.7")]) == ""

  test "PGSSLNEGOTIATION=postgres, libpq's default, is accepted":
    check judged(verifying, [("PGSSLNEGOTIATION", "postgres")]) == ""
    check "PGSSLNEGOTIATION=direct" in
          judged(verifying, [("PGSSLNEGOTIATION", "direct")]) # control

  test "PGSSLROOTCERT does not stand in for the string's sslrootcert":
    let s = "host=192.0.2.7 dbname=appdb sslmode=verify-full"
    let reason = judged(s, [("PGSSLROOTCERT", caFile)])
    checkpoint reason
    check "(sslrootcert); this one names none" in reason
    check judged(s & " sslrootcert=" & caFile) == "" # vacuity

  test "PGSSLMODE does not stand in for the string's sslmode":
    let s = "host=192.0.2.7 dbname=appdb sslrootcert=" & caFile
    let reason = judged(s, [("PGSSLMODE", "verify-full")])
    checkpoint reason
    check "this one has sslmode=(unset)" in reason
    check judged(s & " sslmode=verify-full") == "" # vacuity

  test "a refusal: PgConnectionError, 08001, refused before connecting":
    let s = "host=192.0.2.7 dbname=appdb sslmode=require"
    let reason = judged(s)
    check reason.len > 0
    var state, message = "(not raised)"
    withEnv(newSeq[(string, string)]()):
      try:
        requireVerifiedTls(s)
      except PgConnectionError as e:
        (state, message) = (e.sqlState, e.msg)
    check state == "08001"
    check message == "refused before connecting: " & reason
