# SPDX-License-Identifier: Apache-2.0

## SHA-256, as FIPS 180-4 specifies it (Secure Hash Standard, §4.1.2 and
## §4.2.2 for the functions and constants, §5.1.1 for the padding, §5.3.3
## for the initial hash value and §6.2.2 for the computation):
## https://nvlpubs.nist.gov/nistpubs/FIPS/NIST.FIPS.180-4.pdf
##
## The library names its protocol-level prepared statements with it
## (`stmtName` in core/types.nim), and those names must be identical in every
## process, on every host, in every version of the library: PgBouncer tracks a
## client's prepared statements by name. It is carried here, in a few dozen
## lines of plain Nim, so that naming a statement needs no cryptographic
## library at run time. It is not used for anything that needs a
## cryptographic guarantee, and it makes no attempt at constant-time
## execution, which naming statements does not need.
##
## tests/unit/t_statement_names.nim checks it against the example vectors
## NIST publishes for SHA-256, including the padding boundaries at 55, 56 and
## 64 bytes and a message of a million bytes.

const
  roundConstants: array[64, uint32] = [
    0x428a2f98'u32, 0x71374491'u32, 0xb5c0fbcf'u32, 0xe9b5dba5'u32,
    0x3956c25b'u32, 0x59f111f1'u32, 0x923f82a4'u32, 0xab1c5ed5'u32,
    0xd807aa98'u32, 0x12835b01'u32, 0x243185be'u32, 0x550c7dc3'u32,
    0x72be5d74'u32, 0x80deb1fe'u32, 0x9bdc06a7'u32, 0xc19bf174'u32,
    0xe49b69c1'u32, 0xefbe4786'u32, 0x0fc19dc6'u32, 0x240ca1cc'u32,
    0x2de92c6f'u32, 0x4a7484aa'u32, 0x5cb0a9dc'u32, 0x76f988da'u32,
    0x983e5152'u32, 0xa831c66d'u32, 0xb00327c8'u32, 0xbf597fc7'u32,
    0xc6e00bf3'u32, 0xd5a79147'u32, 0x06ca6351'u32, 0x14292967'u32,
    0x27b70a85'u32, 0x2e1b2138'u32, 0x4d2c6dfc'u32, 0x53380d13'u32,
    0x650a7354'u32, 0x766a0abb'u32, 0x81c2c92e'u32, 0x92722c85'u32,
    0xa2bfe8a1'u32, 0xa81a664b'u32, 0xc24b8b70'u32, 0xc76c51a3'u32,
    0xd192e819'u32, 0xd6990624'u32, 0xf40e3585'u32, 0x106aa070'u32,
    0x19a4c116'u32, 0x1e376c08'u32, 0x2748774c'u32, 0x34b0bcb5'u32,
    0x391c0cb3'u32, 0x4ed8aa4a'u32, 0x5b9cca4f'u32, 0x682e6ff3'u32,
    0x748f82ee'u32, 0x78a5636f'u32, 0x84c87814'u32, 0x8cc70208'u32,
    0x90befffa'u32, 0xa4506ceb'u32, 0xbef9a3f7'u32, 0xc67178f2'u32]
    ## FIPS 180-4 §4.2.2: the first 32 bits of the fractional parts of the
    ## cube roots of the first 64 primes.

  initialHash: array[8, uint32] = [
    0x6a09e667'u32, 0xbb67ae85'u32, 0x3c6ef372'u32, 0xa54ff53a'u32,
    0x510e527f'u32, 0x9b05688c'u32, 0x1f83d9ab'u32, 0x5be0cd19'u32]
    ## FIPS 180-4 §5.3.3: the first 32 bits of the fractional parts of the
    ## square roots of the first 8 primes.

  blockSize = 64
  hexDigits = "0123456789abcdef"

type
  Sha256Digest* = array[32, byte]

# Nim's unsigned arithmetic wraps modulo 2^32 and is never overflow-checked,
# which is the addition FIPS 180-4 specifies.

func rotr(x: uint32; n: int): uint32 {.inline.} =
  (x shr n) or (x shl (32 - n))

func compress(state: var array[8, uint32]; blk: openArray[byte]) =
  ## One block of 64 bytes (FIPS 180-4 §6.2.2).
  var w: array[64, uint32]
  for t in 0 ..< 16:
    w[t] = (uint32(blk[4 * t]) shl 24) or (uint32(blk[4 * t + 1]) shl 16) or
           (uint32(blk[4 * t + 2]) shl 8) or uint32(blk[4 * t + 3])
  for t in 16 ..< 64:
    let s0 = rotr(w[t - 15], 7) xor rotr(w[t - 15], 18) xor (w[t - 15] shr 3)
    let s1 = rotr(w[t - 2], 17) xor rotr(w[t - 2], 19) xor (w[t - 2] shr 10)
    w[t] = w[t - 16] + s0 + w[t - 7] + s1
  var
    a = state[0]
    b = state[1]
    c = state[2]
    d = state[3]
    e = state[4]
    f = state[5]
    g = state[6]
    h = state[7]
  for t in 0 ..< 64:
    let bigSigma1 = rotr(e, 6) xor rotr(e, 11) xor rotr(e, 25)
    let choose = (e and f) xor ((not e) and g)
    let t1 = h + bigSigma1 + choose + roundConstants[t] + w[t]
    let bigSigma0 = rotr(a, 2) xor rotr(a, 13) xor rotr(a, 22)
    let majority = (a and b) xor (a and c) xor (b and c)
    let t2 = bigSigma0 + majority
    h = g
    g = f
    f = e
    e = d + t1
    d = c
    c = b
    b = a
    a = t1 + t2
  state[0] += a
  state[1] += b
  state[2] += c
  state[3] += d
  state[4] += e
  state[5] += f
  state[6] += g
  state[7] += h

func sha256*(data: openArray[byte]): Sha256Digest =
  ## The SHA-256 digest of `data`.
  var state = initialHash
  let whole = data.len div blockSize
  for i in 0 ..< whole:
    compress(state, data.toOpenArray(i * blockSize, i * blockSize +
        blockSize - 1))
  # The padding (FIPS 180-4 §5.1.1): the rest of the message, a 1 bit, zeros
  # up to 56 bytes modulo 64, and the message's length in bits as a 64-bit
  # big-endian number. That is one block when the rest is under 56 bytes, and
  # two otherwise.
  var tail: array[2 * blockSize, byte]
  let rest = data.len - whole * blockSize
  for i in 0 ..< rest:
    tail[i] = data[whole * blockSize + i]
  tail[rest] = 0x80
  let tailLen = if rest < blockSize - 8: blockSize else: 2 * blockSize
  let bits = uint64(data.len) * 8
  for i in 0 ..< 8:
    tail[tailLen - 1 - i] = byte((bits shr (8 * i)) and 0xff)
  compress(state, tail.toOpenArray(0, blockSize - 1))
  if tailLen == 2 * blockSize:
    compress(state, tail.toOpenArray(blockSize, 2 * blockSize - 1))
  for i in 0 ..< 8:
    result[4 * i] = byte(state[i] shr 24)
    result[4 * i + 1] = byte((state[i] shr 16) and 0xff)
    result[4 * i + 2] = byte((state[i] shr 8) and 0xff)
    result[4 * i + 3] = byte(state[i] and 0xff)

func sha256*(data: string): Sha256Digest =
  ## The SHA-256 digest of the bytes of `data`.
  sha256(data.toOpenArrayByte(0, data.high))

func toHex*(digest: Sha256Digest): string =
  ## Lower-case hexadecimal, two digits per byte.
  result = newStringOfCap(2 * digest.len)
  for b in digest:
    result.add hexDigits[int(b shr 4)]
    result.add hexDigits[int(b and 0x0f)]

func sha256Hex*(data: string): string =
  ## The lower-case hexadecimal SHA-256 digest of the bytes of `data`.
  toHex(sha256(data))
