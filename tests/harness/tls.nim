# SPDX-License-Identifier: Apache-2.0

## A certificate authority made for one test run, and the server certificate
## it signs, for connections with `sslmode=verify-full`.
##
## With `verify-full`, libpq checks that the server's certificate chains to
## the root named by `sslrootcert` and that it names the host the client
## connected to (https://www.postgresql.org/docs/17/libpq-ssl.html). The
## server certificate therefore names `localhost`, `127.0.0.1` and `::1` as
## subject alternative names, and clients connect with `host=localhost
## hostaddr=127.0.0.1`: the name is verified, and no name is resolved.
## PostgreSQL and PgBouncer serve the same certificate.
##
## The keys are ECDSA P-256, which is fast to generate and which libpq,
## PostgreSQL and PgBouncer (all on OpenSSL) accept. Everything is made with
## the `openssl` command-line tool and lives in the run's directory; the
## private keys are readable only by their owner, which PostgreSQL requires of
## its key (https://www.postgresql.org/docs/17/ssl-tcp.html).

import std/[os, random, strutils]
import procs

type
  TlsError* = object of CatchableError

  TestCa* = object
    dir*: string
    caCert*: string     ## PEM: the root a client trusts (`sslrootcert`).
    caKey*: string      ## PEM: kept, so a later test can sign more.
    serverCert*: string ## PEM, signed by the CA.
    serverKey*: string  ## PEM, mode 0600.

const
  serverNames* = ["localhost", "127.0.0.1", "::1"]
    ## The names the server certificate carries.
  validityDays = "7"
  keyAlgorithm = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1"]

proc subjectAltNames(): string =
  ## `DNS:localhost, IP:127.0.0.1, IP:::1`
  var names: seq[string]
  for name in serverNames:
    let isAddress = name.contains(':') or name[0].isDigit
    names.add (if isAddress: "IP:" else: "DNS:") & name
  names.join(", ")

proc createTestCa*(dir: string): TestCa =
  ## Generates the CA and the server certificate into `dir`, with the
  ## `openssl` on `PATH`.
  let openssl = findExe("openssl", followSymlinks = false)
  if openssl.len == 0:
    raise newException(TlsError, "openssl is not on PATH; " &
      "run the tests in the dev shell (nix develop)")
  createDir(dir)
  result = TestCa(
    dir: dir,
    caCert: dir / "ca.crt",
    caKey: dir / "ca.key",
    serverCert: dir / "server.crt",
    serverKey: dir / "server.key")
  let log = dir / "openssl.log"
  let csr = dir / "server.csr"
  let extensions = dir / "server.ext"

  runTool("openssl-ca", openssl,
    @["req", "-x509", "-new", "-nodes"] & @keyAlgorithm & @[
      "-keyout", result.caKey,
      "-out", result.caCert,
      "-days", validityDays,
      "-subj", "/CN=nim-faststreams-pg test CA",
      "-addext", "basicConstraints=critical,CA:TRUE",
      "-addext", "keyUsage=critical,keyCertSign,cRLSign"],
    log)

  runTool("openssl-server-key", openssl,
    @["req", "-new", "-nodes"] & @keyAlgorithm & @[
      "-keyout", result.serverKey,
      "-out", csr,
      "-subj", "/CN=localhost"],
    log)

  let lines = [
    "basicConstraints = critical, CA:FALSE",
    "keyUsage = critical, digitalSignature",
    "extendedKeyUsage = serverAuth",
    "subjectAltName = " & subjectAltNames()]
  writeFile(extensions, lines.join("\n") & "\n")
  var rng = initRand()
  runTool("openssl-server-cert", openssl, [
      "x509", "-req",
      "-in", csr,
      "-CA", result.caCert,
      "-CAkey", result.caKey,
      "-set_serial", "0x" & toHex(rng.rand(int64.high)),
      "-days", validityDays,
      "-extfile", extensions,
      "-out", result.serverCert],
    log)

  for key in [result.caKey, result.serverKey]:
    setFilePermissions(key, {fpUserRead, fpUserWrite})
  removeFile(csr)
