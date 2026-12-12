# SPDX-License-Identifier: Apache-2.0

## test_prepare_script_reader: `parsePrepareScript` reads a file of `PREPARE`
## statements into declarations, and refuses any other file.
##
## Scenarios:
## - A file whose statements hide semicolons where they do not end a
##   statement (a string literal, an `E'...'` literal with a backslash
##   escape, a quoted identifier, dollar quotes with and without a tag, a
##   `--` comment and a nested `/* */` comment), a quoted statement name, a
##   name in capitals, a type list with a parenthesized type and a type of
##   several words, and a statement without a type list: each body is the
##   file's text between `AS` and its semicolon, compared with the slice of
##   the file it must be, and each name and type list as written.
## - The comment lines directly above a statement are its comments; those
##   separated from it by a blank line, or by another statement, are not.
## - `toStatement` derives the library's name from the body and the type
##   names: the same declaration gives the same name, another type list
##   another name, and never the file's name.
## - Refused, with `PgUsageError` naming the line: a statement other than
##   `PREPARE`; a `PREPARE` without its semicolon; a name used twice; an
##   unterminated string; a `PREPARE` without `AS`.
##
## Vacuity guards: the file of the first scenario yields exactly the six
## declarations it holds, so a reader that stopped early, or found more
## statements than there are, fails; and each body is compared with an
## independently computed slice of the file, never with the reader's own
## output.
##
## Falsifying mutations, each run by this program in a child process:
## - `FASTSTREAMS_PG_TEST_STATEMENTS=body_normalized` (white space folded):
##   the body test fails, while the refusal test passes.
## - `FASTSTREAMS_PG_TEST_STATEMENTS=accept_other` (a statement other than
##   PREPARE skipped): the refusal test fails, while the body test passes.
##
## Stand-ins: none; the reader needs no server.

import std/[strutils, tables, unittest]
import faststreams_pg/core/surface
import faststreams_pg/private/test_switches
import ../helpers/faults

const script = """-- A file header, separated by a blank line from what follows.

-- Reads one item.
-- Issued by: reader_role.
PREPARE read_item (int8) AS
  SELECT id, 'a; b' AS label, E'it\'s; here' AS esc
    FROM items WHERE id = $1;
-- Not this one's: a statement follows.
PREPARE "Quoted Name" (numeric(10, 2), timestamp with time zone) AS SELECT $1::text || ';' -- a comment; with a semicolon
  , $2 /* a /* nested */ comment; */;

-- Separated by a blank line.

PREPARE NoTypes AS SELECT "odd;column" FROM "odd;table";
PREPARE dollar_bodies (text) AS
  SELECT $$a;b$$ || $tag$c;$$;d$tag$ || $1;
-- Directly above.
PREPARE empty_types () AS SELECT 1;
/* a block comment between statements */
PREPARE last_one(int4,text)AS SELECT $1, $2
;
"""

proc sliceThrough(text, after, through: string): string =
  ## The text from the first character after `after` that is not white
  ## space, through the end of the next `through`: how the test itself
  ## finds a body, independently of the reader.
  var i = text.find(after) + after.len
  while text[i] in Whitespace: inc i
  text[i ..< text.find(through, i) + through.len]

recordResultsIfChild()

suite "test_prepare_script_reader":
  test "test_prepare_script_bodies_are_the_files_text":
    let decls = parsePrepareScript(script)
    check decls.len == 6
    if decls.len == 6:
      check decls[0].name == "read_item"
      check decls[0].paramTypeNames == @["int8"]
      check decls[0].body == script.sliceThrough("read_item (int8) AS",
                                                 "= $1")
      check decls[0].comments == @["Reads one item.",
                                   "Issued by: reader_role."]
      check decls[1].name == "Quoted Name"
      check decls[1].paramTypeNames == @["numeric(10, 2)",
                                         "timestamp with time zone"]
      check decls[1].body == script.sliceThrough("with time zone) AS",
                                                 "comment; */")
      check decls[1].comments == @["Not this one's: a statement follows."]
      check decls[2].name == "notypes"
      check decls[2].paramTypeNames.len == 0
      check decls[2].body == "SELECT \"odd;column\" FROM \"odd;table\""
      check decls[2].comments.len == 0
      check decls[3].name == "dollar_bodies"
      check decls[3].body == "SELECT $$a;b$$ || $tag$c;$$;d$tag$ || $1"
      check decls[4].name == "empty_types"
      check decls[4].paramTypeNames.len == 0
      check decls[4].comments == @["Directly above."]
      check decls[5].name == "last_one"
      check decls[5].paramTypeNames == @["int4", "text"]
      check decls[5].body == "SELECT $1, $2"
      check decls[5].comments.len == 0
      # Every body is a slice of the file, byte for byte.
      for d in decls:
        checkpoint d.name
        check script.find(d.body) >= 0

  test "test_prepare_script_statement_names":
    let d = parsePrepareScript(script)[0]
    let s = d.toStatement
    check s.sql == d.body
    check s.paramTypeNames == @["int8"]
    check s.name == d.toStatement.name
    check s.name != d.name
    check s.name.startsWith("s") and s.name.len == 25
    var other = d
    other.paramTypeNames = @["int4"]
    check other.toStatement.name != s.name
    check statement(d.body).name != s.name

  test "test_prepare_script_refusals":
    for (text, line) in [
        ("PREPARE a AS SELECT 1;\nSELECT 2;\n", 2),
        ("-- fine\nPREPARE a AS SELECT 1\n", 2),
        ("PREPARE a AS SELECT 1;\n\nPREPARE a AS SELECT 2;\n", 3),
        ("PREPARE a AS SELECT 'open;\n", 1),
        ("PREPARE a (int4) SELECT 1;\n", 1),
        ("CREATE TABLE t (id int);\n", 1)]:
      checkpoint text
      try:
        discard parsePrepareScript(text)
        check false
      except PgUsageError as e:
        check ("at line " & $line & ":") in e.msg
        check e.sqlState == ""

if not isChild():
  for (value, mustFail, mustPass) in [
      ("body_normalized", "test_prepare_script_bodies_are_the_files_text",
       "test_prepare_script_refusals"),
      ("accept_other", "test_prepare_script_refusals",
       "test_prepare_script_bodies_are_the_files_text")]:
    let label = statementsSwitch & "=" & value
    suite "test_prepare_script_reader: falsifying mutation " & label:
      let run = runChild([(statementsSwitch, value)])
      test "killed by " & label & ": " & mustFail:
        checkpoint run.report
        check run.results.hasKey(mustFail)
        check not run.results.getOrDefault(mustFail, true)
      test "still passes under " & label & ": " & mustPass:
        check run.results.getOrDefault(mustPass, false)
