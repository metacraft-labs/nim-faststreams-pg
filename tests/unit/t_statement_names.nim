# SPDX-License-Identifier: Apache-2.0

## test_statement_names_are_stable: the protocol-level name the library
## gives a statement is a fixed function of its text and parameter types, so
## that PgBouncer, which tracks a client's prepared statements by name
## (https://www.pgbouncer.org/config.html#max_prepared_statements), sees the
## same names from every process and every version of the library.
##
## Scenarios:
## - The names of a fixed set of generic statements equal recorded
##   constants. The set covers statements without parameters, with one and
##   with many, parameter types left to the server (OID 0), the largest OID,
##   text outside ASCII, an empty text, and texts whose hashed key is 55, 56,
##   63, 64, 65, 119 and 120 bytes long: the lengths at which SHA-256's
##   padding moves to another block (FIPS 180-4 §5.1.1).
## - `statement` and `stmtName` agree, and a name is "s" and 24 lower-case
##   hexadecimal digits: 25 characters, inside PostgreSQL's 63-byte limit on
##   identifiers.
## - Changing the text, a parameter type or the number of parameters changes
##   the name.
## - The library's SHA-256 gives the digests NIST publishes for its SHA-256
##   examples (https://csrc.nist.gov/projects/cryptographic-standards-and-guidelines/example-values):
##   the empty message, "abc", the two-block 448-bit and 896-bit messages, and
##   a million times "a".
##
## Vacuity guard: the recorded names are distinct and all 18 statements are
## checked, so a table that lost entries, or a name function that ignored its
## input, cannot pass.
##
## Stand-ins: none; nothing here talks to a server.

import std/[sequtils, sets, strutils, unittest]
import faststreams_pg/asyncdispatch
import faststreams_pg/private/sha256

type NameCase = tuple[sql: string; types: seq[Oid]; name: string]

proc oids(xs: varargs[uint32]): seq[Oid] =
  for x in xs: result.add Oid(x)

let manyParams = toSeq(1 .. 120).mapIt("$" & $it & "::int4 AS c" & $it).join(", ")

let cases: seq[NameCase] = @[
  ("SELECT 1", oids(), "se004ebd5b5532a4b85984a62"),
  ("", oids(), "se3b0c44298fc1c149afbf4c8"),
  ("SELECT id, name, qty FROM items WHERE id = $1", oids(20),
   "sf143be4c97c94820c3f2e87b"),
  ("INSERT INTO items (name, qty) VALUES ($1, $2) RETURNING id", oids(25, 23),
   "s977f86c7ceeb1eab03a1011e"),
  ("UPDATE items SET qty = qty + $2 WHERE id = $1", oids(20, 23),
   "sc29b80183a344581446f6a62"),
  ("DELETE FROM items WHERE id = $1", oids(20), "sb88193d845b14a4cffca3af8"),
  ("SELECT $1::text || $2::text", oids(0, 0), "s286c1eb0c127b90f1fd868e8"),
  ("SELECT $1::uuid, $2::jsonb, $3::timestamptz", oids(2950, 3802, 1184),
   "se0de4e1c63770689090553cb"),
  ("SELECT $1", oids(4294967295'u32), "s4bdbe92e3e740b7f119a516a"),
  ("SELECT 'żółw' AS name, 'κόσμε' AS greeting", oids(),
   "se33cabf8d572b9b9fdca06a6"),
  # Keys of 55, 56, 63, 64, 65, 119 and 120 bytes: "SELECT '" (8), the
  # x's, "'" (1).
  ("SELECT '" & 'x'.repeat(46) & "'", oids(), "sbd894a2650b145e6560fb962"),
  ("SELECT '" & 'x'.repeat(47) & "'", oids(), "s18fea8557270cfeb3bc83987"),
  ("SELECT '" & 'x'.repeat(54) & "'", oids(), "sa56934b321843e230624f250"),
  ("SELECT '" & 'x'.repeat(55) & "'", oids(), "s7045a13cc39eaef8233aa22b"),
  ("SELECT '" & 'x'.repeat(56) & "'", oids(), "s45a1908806a97c3b7395f78f"),
  ("SELECT '" & 'x'.repeat(110) & "'", oids(), "s88150b6dd3226215b7fbfead"),
  ("SELECT '" & 'x'.repeat(111) & "'", oids(), "s20a348139cbde6fc01eb4bb5"),
  ("SELECT " & manyParams, toSeq(1 .. 120).mapIt(Oid(23)),
   "sf4f1a7b30ab73525fbfd369a"),
]

proc keyLen(c: NameCase): int =
  ## The length of what the name hashes: the text, then a NUL byte and the
  ## decimal OID of each parameter type.
  result = c.sql.len
  for t in c.types: result += 1 + len($t)

suite "test_statement_names_are_stable":
  test "the recorded set: 18 statements, distinct names":
    check cases.len == 18
    check cases.mapIt(it.name).toHashSet.len == cases.len

  test "the set reaches each padding boundary of SHA-256":
    let lengths = cases.mapIt(keyLen(it))
    for boundary in [0, 55, 56, 63, 64, 65, 119, 120]:
      check boundary in lengths

  for i, c in cases:
    test "statement " & $i & " (" & $keyLen(c) & " bytes hashed) keeps its name":
      check stmtName(c.sql, c.types) == c.name
      check statement(c.sql, c.types).name == c.name

  test "a name is \"s\" and 24 lower-case hexadecimal digits":
    for c in cases:
      let name = stmtName(c.sql, c.types)
      check name.len == 25
      check name[0] == 's'
      check name[1 .. ^1].allCharsInSet(HexDigits - {'A' .. 'F'})

  test "the text, a parameter type and the parameter count are all in the name":
    let base = stmtName("SELECT $1", oids(23))
    check stmtName("SELECT  $1", oids(23)) != base
    check stmtName("SELECT $1", oids(20)) != base
    check stmtName("SELECT $1", oids(23, 23)) != base
    check stmtName("SELECT $1", oids()) != base

suite "test_statement_names_are_stable: SHA-256 against NIST's examples":
  test "the empty message":
    check sha256Hex("") ==
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
  test "\"abc\" (one block)":
    check sha256Hex("abc") ==
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
  test "a 448-bit message (the padding takes a second block)":
    check sha256Hex("abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq") ==
      "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"
  test "an 896-bit message (two blocks of data)":
    check sha256Hex("abcdefghbcdefghicdefghijdefghijkefghijklfghijklm" &
                    "ghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrs" &
                    "mnopqrstnopqrstu") ==
      "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1"
  test "a million times \"a\"":
    check sha256Hex('a'.repeat(1_000_000)) ==
      "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"
