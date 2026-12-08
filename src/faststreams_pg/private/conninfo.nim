# SPDX-License-Identifier: Apache-2.0

## How the library names a connection string in its messages: as libpq reads
## it, with every secret masked.
##
## A connection string can carry secrets: the password, and the passphrase
## of the client's TLS key (`sslpassword`). A connection error, or a pool's
## log line about a failed connection, names its target so that an operator
## can tell which server and role it is about, and it must show neither.
## libpq reads two forms of connection string
## (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-CONNSTRING),
## and a secret can sit in many places in them: in the keyword/value form,
## quoted with spaces or escaped quotes in it, or with spaces around its `=`;
## in a URI, as the password of its user information
## (`postgresql://user:secret@host/db`) or as a query parameter
## (`?password=secret`), percent-encoded or not. So the secrets are found by
## libpq's own parser, `PQconninfoParse`
## (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-PQCONNINFOPARSE),
## and nothing of the string is shown as written: `redactedConnInfo` builds
## a keyword/value string from what libpq parsed. `host`, `hostaddr`, `port`,
## `dbname` and `user` come first, then every other keyword the string sets,
## in libpq's order, and each secret one reads `keyword=…`. A keyword is
## secret when libpq marks it as a password field (`dispchar` "*",
## https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-PQCONNDEFAULTS),
## as it marks `password` and `sslpassword`, and would mark any such keyword
## a later libpq adds; those two are masked whatever libpq says.
##
## A string libpq cannot parse is not shown at all (`none`): there is no
## telling where a secret begins in it. libpq's message about it is dropped
## unread as well, since it can quote the string, the password included (for
## some mistakes in a URI it quotes the whole of it).
##
## TEST BUILDS (private/test_switches.nim) read `FASTSTREAMS_PG_TEST_REDACT`:
## `password_token` masks only a whitespace-separated token that begins with
## `password=` and shows the rest of the string as written, the fault
## tests/unit/t_redacted_targets.nim must catch.

import std/[options, strutils]
import ./libpq
when defined(faststreamsPgTestSwitches):
  import ./test_switches

export options

const
  Masked* = "…" ## what a secret value is shown as
  SecretKeywords = ["password", "sslpassword"]
    ## masked whatever libpq's table of keywords says
  LeadingKeywords = ["host", "hostaddr", "port", "dbname", "user"]
    ## shown first, in this order: they say which server and which role

proc shownValue(value: string): string =
  ## `value` as a keyword/value connection string writes it: as it is when it
  ## needs no quoting, otherwise in single quotes, with backslashes and single
  ## quotes escaped
  ## (https://www.postgresql.org/docs/17/libpq-connect.html#LIBPQ-CONNSTRING-KEYWORD-VALUE).
  if value.len > 0 and not value.contains(Whitespace + {'\'', '\\'}):
    value
  else:
    "'" & value.multiReplace(("\\", "\\\\"), ("'", "\\'")) & "'"

proc redactedConnInfo*(conninfo: string): Option[string] =
  ## `conninfo` as the library's messages name it (module header): built
  ## from what libpq parsed, every secret masked. `none` when libpq cannot
  ## parse it.
  when defined(faststreamsPgTestSwitches):
    if switchValue(redactSwitch) == "password_token":
      var tokens: seq[string] = @[]
      for t in conninfo.splitWhitespace:
        tokens.add(if t.startsWith("password="): "password=" & Masked else: t)
      return some(tokens.join(" "))
  var err: cstring = nil
  let opts = PQconninfoParse(conninfo.cstring, addr err)
  if opts == nil:
    # Unparsable, or libpq ran out of memory. Its message is not read: it can
    # quote the string (module header).
    if err != nil: PQfreemem(err)
    return none(string)
  defer: PQconninfoFree(opts)
  var leading = newSeq[string](LeadingKeywords.len)
  var rest: seq[string] = @[]
  var i = 0
  while opts[i].keyword != nil:
    let o = opts[i]
    inc i
    if o.val == nil: continue # a keyword the string does not set
    let keyword = $o.keyword
    let secret = keyword in SecretKeywords or
                 (o.dispchar != nil and $o.dispchar == "*")
    let shown = keyword & "=" & (if secret: Masked else: shownValue($o.val))
    let at = LeadingKeywords.find(keyword)
    if at >= 0: leading[at] = shown
    else: rest.add shown
  var parts: seq[string] = @[]
  for s in leading:
    if s.len > 0: parts.add s
  some((parts & rest).join(" "))
