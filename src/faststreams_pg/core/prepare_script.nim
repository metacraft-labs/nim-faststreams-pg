# SPDX-License-Identifier: Apache-2.0

## PREPARE scripts: SQL files of `PREPARE name (types) AS statement;`, which
## some databases keep so that their own test suites prepare and plan the
## very text an application runs
## (https://www.postgresql.org/docs/17/sql-prepare.html).
##
## A program uses such a file in one of two ways:
## * IMPORTED AT THE PROTOCOL LEVEL, under every profile: `parsePrepareScript`
##   reads the file into declarations, and `toStatement` makes each one a
##   statement of the library, prepared by the library's own named
##   statements (core/batch.nim). Through PgBouncer's transaction pooling,
##   where an SQL `PREPARE` lasts only as long as the server connection it
##   ran on, this is the way that works: PgBouncer tracks protocol-level
##   statements and prepares them again wherever a transaction lands
##   (https://www.pgbouncer.org/config.html#max_prepared_statements).
## * RUN AS A SCRIPT on a `session` connection (`runScript`, by the simple
##   query protocol), after which the statements it prepared are run by
##   their names as external statements (`external`).
##
## THE READER. A declaration holds the statement's name as the file writes
## it (the application's key for it: unquoted names are folded to lower
## case, as the server folds them, and quoted ones kept as written), its
## parameter type names, its body and the comment lines directly above it.
## The body is the text after `AS`, from its first character that is not
## white space up to the semicolon that ends the statement, with the white
## space before that semicolon left out: byte for byte what the file holds
## there. The semicolon is found by a lexer that skips string literals
## (with `''`, and backslash escapes in `E'...'`), quoted identifiers, dollar
## quotes and comments, both `--` and nested `/* */`
## (https://www.postgresql.org/docs/17/sql-syntax-lexical.html). The comment
## lines directly above a statement are the `--` lines with no blank line
## between them and the `PREPARE`, each without its `--` and the white space
## around its text. A file holding anything but `PREPARE` statements, white
## space and comments, a `PREPARE` without its terminating semicolon, or two
## statements of one name, is refused with `PgUsageError`, which names the
## line.

import std/[sets, strutils]
import ./types
when defined(faststreamsPgTestSwitches):
  import ../private/test_switches

type
  PrepareDecl* = object
    ## One `PREPARE` of a script (module header, THE READER).
    name*: string          ## the file's name: the application's key
    paramTypeNames*: seq[string]
    body*: string          ## byte for byte
    comments*: seq[string] ## the comment lines directly above it

  Lexer = object
    text: string
    pos: int

proc lineAt(l: Lexer; pos: int): int =
  ## The 1-based line of `pos`.
  result = 1
  for i in 0 ..< min(pos, l.text.len):
    if l.text[i] == '\n': inc result

proc refuse(l: Lexer; pos: int; what: string) =
  raise usageError("the PREPARE script is refused at line " & $l.lineAt(pos) &
                   ": " & what)

proc at(l: Lexer; s: string): bool = l.text.continuesWith(s, l.pos)

proc peek(l: Lexer; ahead = 0): char =
  if l.pos + ahead < l.text.len: l.text[l.pos + ahead] else: '\0'

const SqlIdentStart = {'a' .. 'z', 'A' .. 'Z', '_', '\x80' .. '\xFF'}
const SqlIdentChars = SqlIdentStart + {'0' .. '9', '$'}

proc atKeyword(l: Lexer; word: string): bool =
  ## `word`, in any case, at the cursor, not followed by an identifier's
  ## character.
  if l.pos + word.len > l.text.len: return false
  if cmpIgnoreCase(l.text[l.pos ..< l.pos + word.len], word) != 0: return false
  l.peek(word.len) notin SqlIdentChars

proc skipBlockComment(l: var Lexer) =
  ## A `/* */` comment, which nests in PostgreSQL.
  let start = l.pos
  var depth = 0
  while l.pos < l.text.len:
    if l.at("/*"):
      inc depth
      l.pos += 2
    elif l.at("*/"):
      dec depth
      l.pos += 2
      if depth == 0: return
    else:
      inc l.pos
  l.refuse(start, "a /* comment is not closed")

proc skipLineComment(l: var Lexer): string =
  ## A `--` comment up to the end of its line, not including the line feed;
  ## returns its text.
  l.pos += 2
  let start = l.pos
  while l.pos < l.text.len and l.text[l.pos] != '\n': inc l.pos
  l.text[start ..< l.pos]

proc skipQuoted(l: var Lexer; quote: char; backslashes: bool) =
  ## A string literal or a quoted identifier, the cursor on its opening
  ## quote; a doubled quote stands for one, and in an `E'...'` literal a
  ## backslash escapes the next character.
  let start = l.pos
  inc l.pos
  while l.pos < l.text.len:
    let ch = l.text[l.pos]
    if backslashes and ch == '\\':
      l.pos += 2
    elif ch == quote:
      if l.peek(1) == quote: l.pos += 2
      else:
        inc l.pos
        return
    else:
      inc l.pos
  l.refuse(start, "a quoted text is not closed")

proc dollarTag(l: Lexer): string =
  ## The dollar quote's tag at the cursor (`$$` or `$tag$`), or "" when
  ## the `$` there opens none (a parameter such as `$1`, or a `$` inside an
  ## identifier).
  if l.peek() != '$': return ""
  if l.pos > 0 and l.text[l.pos - 1] in SqlIdentChars: return ""
  var i = l.pos + 1
  if i < l.text.len and l.text[i] == '$': return "$$"
  if i >= l.text.len or l.text[i] notin SqlIdentStart: return ""
  while i < l.text.len and l.text[i] in SqlIdentChars - {'$'}: inc i
  if i < l.text.len and l.text[i] == '$': l.text[l.pos .. i] else: ""

proc skipDollarQuoted(l: var Lexer; tag: string) =
  let start = l.pos
  let close = l.text.find(tag, l.pos + tag.len)
  if close < 0: l.refuse(start, "a dollar quote " & tag & " is not closed")
  l.pos = close + tag.len

proc skipToken(l: var Lexer) =
  ## Steps over one lexical item of a statement's body: a literal, a quoted
  ## identifier, a dollar quote, a comment, or a single character.
  let ch = l.peek()
  if ch == '\'':
    let escaped = l.pos > 0 and l.text[l.pos - 1] in {'e', 'E'} and
      (l.pos < 2 or l.text[l.pos - 2] notin SqlIdentChars)
    l.skipQuoted('\'', escaped)
  elif ch == '"':
    l.skipQuoted('"', false)
  elif l.at("--"):
    discard l.skipLineComment()
  elif l.at("/*"):
    l.skipBlockComment()
  else:
    let tag = l.dollarTag()
    if tag.len > 0: l.skipDollarQuoted(tag)
    else: inc l.pos

proc skipSpaceAndComments(l: var Lexer) =
  ## Inside a statement's head (its name, types and `AS`).
  while l.pos < l.text.len:
    if l.peek() in Whitespace: inc l.pos
    elif l.at("--"): discard l.skipLineComment()
    elif l.at("/*"): l.skipBlockComment()
    else: return

proc readName(l: var Lexer): string =
  let start = l.pos
  if l.peek() == '"':
    l.skipQuoted('"', false)
    result = l.text[start + 1 ..< l.pos - 1].replace("\"\"", "\"")
    if result.len == 0: l.refuse(start, "an empty quoted name")
  elif l.peek() in SqlIdentStart:
    while l.peek() in SqlIdentChars: inc l.pos
    result = l.text[start ..< l.pos].toLowerAscii
  else:
    l.refuse(start, "PREPARE is not followed by a statement name")

proc readTypes(l: var Lexer): seq[string] =
  ## The parenthesized list of parameter type names, the cursor on its `(`.
  ## A type name may hold parentheses and quotes (`numeric(10, 2)`,
  ## `"my type"`), so the list is split at its own commas only.
  let start = l.pos
  inc l.pos
  var depth = 0
  var item = l.pos
  while true:
    if l.pos >= l.text.len: l.refuse(start, "the type list is not closed")
    let ch = l.peek()
    if ch == '"': l.skipQuoted('"', false)
    elif ch == '(':
      inc depth
      inc l.pos
    elif ch == ')' and depth > 0:
      dec depth
      inc l.pos
    elif ch == ')' or (ch == ',' and depth == 0):
      let t = l.text[item ..< l.pos].strip
      if t.len > 0: result.add t
      elif ch == ',' or result.len > 0:
        l.refuse(l.pos, "an empty parameter type")
      inc l.pos
      if ch == ')': return
      item = l.pos
    else:
      inc l.pos

proc parsePrepareScript*(text: string): seq[PrepareDecl] =
  ## The `PREPARE` statements of `text`, in the file's order (module
  ## header, THE READER). Raises `PgUsageError`, naming the line, for a file
  ## that holds anything else, a statement without its terminating
  ## semicolon, or a name used twice.
  var l = Lexer(text: text)
  var comments: seq[string] = @[]
  var lineFeeds = 0 # since the last comment line: two make a blank line
  var names = initHashSet[string]()
  while l.pos < l.text.len:
    let ch = l.peek()
    if ch == '\n':
      inc lineFeeds
      if lineFeeds >= 2: comments.setLen(0)
      inc l.pos
    elif ch in Whitespace:
      inc l.pos
    elif l.at("--"):
      comments.add l.skipLineComment().strip
      lineFeeds = 0
    elif l.at("/*"):
      l.skipBlockComment()
      comments.setLen(0)
    elif l.atKeyword("PREPARE"):
      let start = l.pos
      l.pos += "PREPARE".len
      l.skipSpaceAndComments()
      var decl = PrepareDecl(name: l.readName(), comments: comments)
      comments = @[]
      lineFeeds = 0
      if decl.name in names:
        l.refuse(start, "the statement " & decl.name & " is prepared twice")
      names.incl decl.name
      l.skipSpaceAndComments()
      if l.peek() == '(':
        decl.paramTypeNames = l.readTypes()
        l.skipSpaceAndComments()
      if not l.atKeyword("AS"):
        l.refuse(l.pos, "the statement " & decl.name & " has no AS")
      l.pos += 2
      while l.pos < l.text.len and l.peek() in Whitespace: inc l.pos
      let bodyStart = l.pos
      while l.pos < l.text.len and l.peek() != ';': l.skipToken()
      if l.pos >= l.text.len:
        l.refuse(start, "the statement " & decl.name &
                 " does not end with a semicolon")
      var bodyEnd = l.pos
      while bodyEnd > bodyStart and l.text[bodyEnd - 1] in Whitespace:
        dec bodyEnd
      decl.body = l.text[bodyStart ..< bodyEnd]
      if decl.body.len == 0:
        l.refuse(start, "the statement " & decl.name & " has no body")
      when defined(faststreamsPgTestSwitches):
        # The fault `body_normalized` (private/test_switches.nim): the body's
        # runs of white space are folded into single spaces, so it is no
        # longer the file's text.
        if switchValue(statementsSwitch) == "body_normalized":
          decl.body = decl.body.splitWhitespace.join(" ")
      inc l.pos # the semicolon
      result.add decl
    else:
      var accept = false
      when defined(faststreamsPgTestSwitches):
        # The fault `accept_other` (private/test_switches.nim): a statement
        # other than PREPARE is skipped instead of refused.
        accept = switchValue(statementsSwitch) == "accept_other"
      if not accept:
        l.refuse(l.pos, "only PREPARE statements and comments may appear")
      while l.pos < l.text.len and l.peek() != ';': l.skipToken()
      inc l.pos
      comments.setLen(0)

proc toStatement*(d: PrepareDecl): Statement =
  ## The library's statement for a declaration: its body, its parameter
  ## types by name, which the pool resolves (core/types.nim, `Statement`),
  ## and a name derived from both (`stmtName`), never the file's name, which
  ## stays the application's key.
  statement(d.body, d.paramTypeNames)
