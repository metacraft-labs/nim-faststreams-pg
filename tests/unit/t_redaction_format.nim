# SPDX-License-Identifier: Apache-2.0

## test_redacted_target_format: the form in which the library's messages name
## a connection string (src/faststreams_pg/private/conninfo.nim,
## `redactedConnInfo`): a keyword/value string built from what libpq parsed,
## with `host`, `hostaddr`, `port`, `dbname` and `user` first, in that order,
## then every other keyword the string sets, each secret one written
## `keyword=…`. tests/unit/t_redacted_targets.nim proves that no secret
## leaks and that the useful parts are there; this program pins down the
## rest of the documented form, which an operator reads and which libpq must
## read back as it was written.
##
## 1. THE ORDER: a string that sets the five leading keywords last, in
##    reverse, beside a password and two other keywords, is named with the
##    five first, in their documented order, followed by exactly the other
##    three, the password written `password=…`.
## 2. SINGLE SPACES: a string that sets only some of the leading keywords is
##    named exactly `host=… user=… password=…`, with nothing in place of the
##    keywords it leaves out.
## 3. QUOTING: values that a keyword/value string must quote (an empty one,
##    one with spaces, single quotes and backslashes, one with a quote and a
##    backslash but no space) are written so that libpq reads the redacted
##    string back to exactly the keywords and values of the original
##    (`parseConnInfo`, libpq's own parser). Each string also sets a keyword
##    that libpq lists after the quoted one, so that a value written without
##    its quotes would swallow it.
##
## Vacuity guards: in 1 the input order differs from the output order, so
## the order is the library's, not the input's; in 3 each case first checks
## that its value really needs quoting: written bare, libpq reads it back
## differently (or not at all).
##
## Stand-ins: none. Nothing is connected; libpq parses every string.

import std/[algorithm, strutils, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/conninfo

proc sortedPairs(conninfo: string): seq[(string, string)] =
  ## The keywords and values libpq reads from `conninfo`, sorted.
  sorted(parseConnInfo(conninfo))

proc bareParses(keyword, value, after: string): seq[(string, string)] =
  ## What libpq reads from `keyword=value after`, `value` written without
  ## quotes or escapes; empty when it cannot parse it.
  try: sortedPairs(keyword & "=" & value & " " & after)
  except PgConnectionError: @[]

suite "test_redacted_target_format":
  test "the order: the five leading keywords first, in order, then the rest":
    let conninfo = "sslmode=disable application_name=reporting " &
                   "password=w5d1c0f2 user=app_user dbname=appdb " &
                   "port=6432 hostaddr=192.0.2.7 host=db.example.com"
    let shown = redactedConnInfo(conninfo)
    check shown.isSome
    let text = shown.get("")
    checkpoint text
    let lead = "host=db.example.com hostaddr=192.0.2.7 port=6432 " &
               "dbname=appdb user=app_user "
    check not conninfo.startsWith(lead) # vacuity: the input is in another order
    check text.startsWith(lead)
    let rest = text[min(lead.len, text.len) .. ^1].split(' ')
    check sorted(rest) == sorted(@["password=" & Masked, "sslmode=disable",
                                   "application_name=reporting"])

  test "single spaces: keywords left out leave nothing in their place":
    let shown = redactedConnInfo("password=w5d1c0f2 user=app_user host=db.example.com")
    check shown.get("") == "host=db.example.com user=app_user password=…"

  test "quoting: an empty value":
    let conninfo = "host=db.example.com options='' application_name=reporting"
    check bareParses("options", "", "application_name=reporting") !=
          sortedPairs(conninfo) # vacuity
    let text = redactedConnInfo(conninfo).get("")
    checkpoint text
    check sortedPairs(text) == sortedPairs(conninfo)

  test "quoting: a value with spaces, single quotes and backslashes":
    let value = "it's a \\ test"
    let conninfo = "host=db.example.com application_name=" &
                   quoteConnValue(value) & " sslmode=disable"
    check ("application_name", value) in parseConnInfo(conninfo)
    check bareParses("application_name", value, "sslmode=disable") !=
          sortedPairs(conninfo) # vacuity
    let text = redactedConnInfo(conninfo).get("")
    checkpoint text
    check sortedPairs(text) == sortedPairs(conninfo)

  test "quoting: a value with a quote and a backslash but no space":
    let value = "o'neil\\x"
    let conninfo = "host=db.example.com application_name=" &
                   quoteConnValue(value) & " sslmode=disable"
    check ("application_name", value) in parseConnInfo(conninfo)
    check bareParses("application_name", value, "sslmode=disable") !=
          sortedPairs(conninfo) # vacuity
    let text = redactedConnInfo(conninfo).get("")
    checkpoint text
    check sortedPairs(text) == sortedPairs(conninfo)
