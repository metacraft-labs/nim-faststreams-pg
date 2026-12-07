# SPDX-License-Identifier: Apache-2.0

## The repository's own checks (scripts/check-license.sh and
## scripts/check-public-hygiene.sh, both run by `just lint`) refuse what they
## exist to refuse, so a clean `just lint` means something.
##
## Scenarios
## - The licence check passes a clean tree, and fails on a missing LICENSE, a
##   LICENSE that is not Apache-2.0, a nimble file with another licence and a
##   source file without an SPDX header.
## - The hygiene check passes a clean tree, and reports each rule once in a
##   tree that breaks every rule: a planning identifier, a project-management
##   repository, a planning issue file, a repository of the organisation that
##   is not on its allow-list, a home-directory path and a Markdown link that
##   leaves the repository.
## - The hygiene check applies its rules to file names too: files with clean
##   contents whose names carry a planning identifier or a
##   project-management repository are each reported by name.
## - The hygiene check of commit messages, by range and by message file (the
##   commit-msg hook), reports a planning identifier and passes a clean
##   message.
##
## Set-up: each case is a scratch git repository under the test's temporary
## directory, with only the files the case needs; the scripts run on it as
## `just lint` runs them on this repository.
##
## Vacuity guards: each check fails on a directory with no files to read, so
## a passing run read something; and each refusal is asserted by the rule's
## name in the output, not only by the exit status.
##
## Stand-ins: none. The checks read real git repositories. The forbidden
## strings are assembled at run time, so this file does not carry them.

import std/[os, osproc, streams, strutils, tempfiles, unittest]

let repoRoot = currentSourcePath().parentDir.parentDir
let licenseCheck = repoRoot / "scripts" / "check-license.sh"
let hygieneCheck = repoRoot / "scripts" / "check-public-hygiene.sh"

proc run(cmd: string; args: openArray[string];
         dir: string): tuple[output: string; code: int] =
  let p = startProcess(cmd, workingDir = dir, args = args,
                       options = {poStdErrToStdOut, poUsePath})
  defer:
    p.close()
  result.output = p.outputStream.readAll()
  result.code = p.waitForExit()

proc git(dir: string; args: varargs[string]) =
  let identity = ["-c", "user.name=Test", "-c", "user.email=test@example.com"]
  let r = run("git", @identity & @args, dir)
  doAssert r.code == 0, "git " & args.join(" ") & ": " & r.output

proc scratchRepo(files: openArray[(string, string)]): string =
  ## A new git repository holding `files` (path, content), all committed.
  result = createTempDir("repo-checks-test-", "")
  git(result, "init", "--quiet")
  for (path, content) in files:
    createDir(parentDir(result / path))
    writeFile(result / path, content)
  if files.len > 0:
    git(result, "add", "--all")
    git(result, "commit", "--quiet", "-m", "test: scratch content")

const
  header = "# SPDX-License-Identifier: Apache-2.0\n"
  noFiles: seq[(string, string)] = @[]
let license = readFile(repoRoot / "LICENSE")
let nimble = header & "license = \"Apache-2.0\"\n"

proc licensedTree(): seq[(string, string)] =
  @[("LICENSE", license), ("demo.nimble", nimble),
    ("src/demo.nim", header & "echo 1\n"),
    ("scripts/x.sh", "#!/bin/sh\n" & header)]

proc without(files: seq[(string, string)];
             path: string): seq[(string, string)] =
  for f in files:
    if f[0] != path:
      result.add f

proc replaced(files: seq[(string, string)];
              path, content: string): seq[(string, string)] =
  result = files.without(path)
  result.add (path, content)

suite "the licence check":
  test "passes a licensed tree":
    let dir = scratchRepo(licensedTree())
    defer:
      removeDir(dir)
    let r = run(licenseCheck, [dir], dir)
    check r.code == 0
    check "read 3 source files" in r.output

  test "fails on each missing or wrong licence statement":
    let cases = {
      "no LICENSE file": licensedTree().without("LICENSE"),
      "is not the Apache License": licensedTree().replaced("LICENSE",
        "MIT License\n"),
      "does not declare license": licensedTree().replaced("demo.nimble",
        header & "license = \"MIT\"\n"),
      "has no 'SPDX-License-Identifier": licensedTree().replaced(
        "src/demo.nim", "echo 1\n")}
    for (message, files) in cases:
      let dir = scratchRepo(files)
      defer:
        removeDir(dir)
      let r = run(licenseCheck, [dir], dir)
      check r.code == 1
      check message in r.output

  test "fails when it finds nothing to read":
    let dir = scratchRepo(noFiles)
    defer:
      removeDir(dir)
    let r = run(licenseCheck, [dir], dir)
    check r.code == 1
    check "found no source files" in r.output

suite "the public-tree hygiene check":
  # Assembled here so that this file itself breaks none of the rules.
  let planningId = "ABC" & "-M3"
  let pmRepo = "acme" & "-pm"
  let issueFile = "issues/" & "2026-01-31-" & "a-title.md"
  let orgRepo = "metacraft-labs/" & "not-a-public-repo"
  let homePath = "/ho" & "me/someone/" & "project"

  test "passes a clean tree":
    let dir = scratchRepo({
      "README.md": "See [the guide](docs/guide.md) and " &
        "https://github.com/metacraft-labs/isonim.\n",
      "docs/guide.md": "Back to the [README](../README.md).\n"})
    defer:
      removeDir(dir)
    let r = run(hygieneCheck, [dir], dir)
    check r.code == 0
    check "read 2 files" in r.output

  test "reports every rule a tree breaks":
    let dir = scratchRepo({
      "a.nim": "# planned in " & planningId & "\n",
      "b.md": "Specified in " & pmRepo & ".\n",
      "c.md": "Recorded as " & issueFile & ".\n",
      "d.nix": "{ url = \"github:" & orgRepo & "\"; }\n",
      "e.sh": "cd " & homePath & "\n",
      "docs/f.md": "See [the plan](../../elsewhere/plan.md).\n"})
    defer:
      removeDir(dir)
    let r = run(hygieneCheck, [dir], dir)
    check r.code == 1
    for rule in ["a.nim: planning-id", "b.md: pm-repo", "c.md: issue-file",
                 "d.nix: org-repo", "e.sh: home-path",
                 "docs/f.md: outside-link"]:
      check rule in r.output
    check "6 problem(s)" in r.output

  test "applies its rules to file names too":
    let byId = "docs/" & planningId & "-notes.md"
    let byRepo = pmRepo & "-pointer.txt"
    let dir = scratchRepo({byId: "Clean contents.\n",
                           byRepo: "Clean contents.\n"})
    defer:
      removeDir(dir)
    let r = run(hygieneCheck, [dir], dir)
    check r.code == 1
    check (byId & " (file name): planning-id") in r.output
    check (byRepo & " (file name): pm-repo") in r.output
    check "2 problem(s)" in r.output

  test "checks commit messages, by range and by message file":
    let dir = scratchRepo({"a.txt": "clean\n"})
    defer:
      removeDir(dir)
    writeFile(dir / "a.txt", "changed\n")
    git(dir, "commit", "--quiet", "-am", "fix: as planned in " & planningId)
    let byRange = run(hygieneCheck, ["--commits", "HEAD~1..HEAD"], dir)
    check byRange.code == 1
    check "planning-id" in byRange.output
    let clean = run(hygieneCheck, ["--commits", "HEAD~1"], dir)
    check clean.code == 0
    check "read 1 commit messages" in clean.output
    writeFile(dir / "message", "docs: mention " & pmRepo & "\n" &
      "# " & planningId & " is in a comment line, which git drops\n")
    let byFile = run(hygieneCheck, ["--message-file", dir / "message"], dir)
    check byFile.code == 1
    check "pm-repo" in byFile.output
    check "planning-id" notin byFile.output

  test "fails when it finds nothing to read":
    let dir = scratchRepo(noFiles)
    defer:
      removeDir(dir)
    let r = run(hygieneCheck, [dir], dir)
    check r.code == 1
    check "found no files" in r.output
