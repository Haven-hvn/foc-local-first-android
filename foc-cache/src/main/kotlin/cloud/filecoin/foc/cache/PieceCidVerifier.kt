package cloud.filecoin.foc.cache

import java.io.File
import java.io.InputStream
import java.io.OutputStream
import java.math.BigInteger
import java.security.MessageDigest

/** Base exception for fail-closed piece commitment parsing and cryptographic verification. */
open class PieceVerificationException(message: String, cause: Throwable? = null) :
    RuntimeException(message, cause)

/** Thrown when a PieceCID string is syntactically invalid or violates FRC-0069 digest rules. */
class MalformedPieceCidException(message: String, cause: Throwable? = null) :
    PieceVerificationException(message, cause)

/**
 * Thrown when a CID is syntactically valid (e.g. CIDv0, UnixFS SHA-256 CIDv1, or legacy CommPv1
 * lacking self-describing padding/height) but uses a codec/multihash commitment unsupported by
 * standalone piece verification.
 */
class PieceIntegrityMismatchException(message: String) : PieceVerificationException(message)

/**
 * Thrown when a syntactically valid CID uses a codec or multihash format not supported by the
 * current piece verifier.
 */
class UnsupportedPieceCommitmentException(message: String) : PieceVerificationException(message)

/** Parsed, validated FRC-0069 PieceCIDv2 parameters. */
internal class ParsedPieceCidV2(
    val cid: String,
    val rawSize: Long,
    val padding: Long,
    val treeHeight: Int,
    val expectedRoot: ByteArray,
)

/**
 * FRC-0069 PieceCIDv2 (`CIDv1` + `0x55` raw + `0x1011` `fr32-sha256-trunc254-padbintree`)
 * parser, streaming Merkle root calculator, and fail-closed verifier.
 */
object PieceCidVerifier {
    private const val CID_V1 = 1L
    private const val RAW_CODEC = 0x55L
    private const val PIECE_V2_MULTIHASH = 0x1011L
    private const val MIN_TREE_HEIGHT = 2
    private const val MAX_SUPPORTED_TREE_HEIGHT = 56
    internal const val IN_BYTES_PER_QUAD = 127
    internal const val NODE_BYTES = 32

    private val BASE32_ALPHABET = "abcdefghijklmnopqrstuvwxyz234567".toCharArray()
    private const val BASE58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

    /**
     * Precomputed roots of all-zero Fr32 subtrees by height:
     *  - `ZERO_TREE_HASHES[0]` = 32 zero bytes (a single zero leaf)
     *  - `ZERO_TREE_HASHES[h]` = `sha256_trunc254(ZERO_TREE_HASHES[h-1] || ZERO_TREE_HASHES[h-1])`
     *
     * Allows trailing zero-padded tree capacity (up to 64 GiB+) to be folded in O(height)
     * without hashing gigabytes of synthetic zero blocks.
     */
    private val ZERO_TREE_HASHES: Array<ByteArray> = run {
        val md = MessageDigest.getInstance("SHA-256")
        val table = Array(MAX_SUPPORTED_TREE_HEIGHT + 2) { ByteArray(NODE_BYTES) }
        for (h in 1 until table.size) {
            md.reset()
            md.update(table[h - 1])
            md.update(table[h - 1])
            val digest = md.digest()
            digest[31] = (digest[31].toInt() and 0x3F).toByte()
            System.arraycopy(digest, 0, table[h], 0, NODE_BYTES)
        }
        table
    }

    internal fun zeroTreeHash(height: Int): ByteArray {
        require(height in ZERO_TREE_HASHES.indices) { "Tree height out of range: $height" }
        return ZERO_TREE_HASHES[height].copyOf()
    }

    /**
     * Strictly parse and validate [pieceCid] per FRC-0069.
     *
     * @throws MalformedPieceCidException if [pieceCid] is syntactically invalid or violates
     *         minimal-varint / minimal-height FRC-0069 rules.
     * @throws UnsupportedPieceCommitmentException if [pieceCid] is a valid CID of another format
     *         (e.g. CIDv0, CommPv1 `baga6ea4seaq...`, or SHA-256 raw CIDv1).
     */
    internal fun parsePieceCidV2(pieceCid: String): ParsedPieceCidV2 {
        if (pieceCid.isBlank()) {
            throw MalformedPieceCidException("PieceCID must not be blank")
        }
        if (pieceCid.length == 46 && pieceCid.startsWith("Qm")) {
            val v0 = decodeBase58BtcOrNull(pieceCid)
            if (v0 != null && v0.size == 34 && v0[0] == 0x12.toByte() && v0[1] == 0x20.toByte()) {
                throw UnsupportedPieceCommitmentException(
                    "CIDv0 (dag-pb sha2-256) is not a supported piece commitment: $pieceCid",
                )
            }
            throw MalformedPieceCidException("Malformed CIDv0 string: $pieceCid")
        }

        val bytes = decodeMultibaseCidBytes(pieceCid)

        val (version, p1) = readMinimalUnsignedVarint(bytes, 0)
            ?: throw MalformedPieceCidException("Invalid CID version varint in '$pieceCid'")
        if (version != CID_V1) {
            throw MalformedPieceCidException("Expected CIDv1 (version 1), got version $version in '$pieceCid'")
        }

        val (codec, p2) = readMinimalUnsignedVarint(bytes, p1)
            ?: throw MalformedPieceCidException("Invalid CID codec varint in '$pieceCid'")
        val (mhCode, p3) = readMinimalUnsignedVarint(bytes, p2)
            ?: throw MalformedPieceCidException("Invalid multihash code varint in '$pieceCid'")
        val (mhLen, p4) = readMinimalUnsignedVarint(bytes, p3)
            ?: throw MalformedPieceCidException("Invalid multihash length varint in '$pieceCid'")

        if (mhLen <= 0L || mhLen > (bytes.size - p4).toLong() || p4 + mhLen.toInt() != bytes.size) {
            throw MalformedPieceCidException(
                "CID multihash length mismatch in '$pieceCid' (declared $mhLen, remaining ${bytes.size - p4})",
            )
        }

        if (codec != RAW_CODEC || mhCode != PIECE_V2_MULTIHASH) {
            throw UnsupportedPieceCommitmentException(
                "Unsupported CID commitment (codec=0x${codec.toString(16)}, multihash=0x${mhCode.toString(16)}) " +
                        "in '$pieceCid'; expected PieceCIDv2 (0x55 + 0x1011)",
            )
        }

        if (mhLen < 34L) {
            throw MalformedPieceCidException("PieceCIDv2 digest too short ($mhLen bytes < 34) in '$pieceCid'")
        }

        val (padding, p5) = readMinimalUnsignedVarint(bytes, p4)
            ?: throw MalformedPieceCidException("Invalid PieceCIDv2 padding varint in '$pieceCid'")

        // FRC-0069: digest MUST be [uvarint padding][uint8 height][32-byte root].
        if (bytes.size - p5 != 33) {
            throw MalformedPieceCidException(
                "Invalid PieceCIDv2 digest layout in '$pieceCid': expected 33 bytes after padding varint, got ${bytes.size - p5}",
            )
        }

        val height = bytes[p5].toInt() and 0xFF
        if (height < MIN_TREE_HEIGHT) {
            throw MalformedPieceCidException("PieceCIDv2 tree height ($height) must be >= $MIN_TREE_HEIGHT in '$pieceCid'")
        }
        if (height > MAX_SUPPORTED_TREE_HEIGHT) {
            throw UnsupportedPieceCommitmentException(
                "PieceCIDv2 tree height ($height) exceeds max supported height ($MAX_SUPPORTED_TREE_HEIGHT)",
            )
        }

        // FRC-0069 minimal-height rule:
        // H == 2 -> P <= 127; H > 2 -> P < 2^(H-3) * 127 (equivalently payloadSize > capacity / 2).
        val maxPadding = if (height == MIN_TREE_HEIGHT) {
            IN_BYTES_PER_QUAD.toLong()
        } else {
            (1L shl (height - 3)) * IN_BYTES_PER_QUAD.toLong() - 1L
        }
        if (padding > maxPadding) {
            throw MalformedPieceCidException(
                "PieceCIDv2 tree height ($height) is non-minimal for padding ($padding) in '$pieceCid'",
            )
        }

        val unpaddedCapacity = (1L shl (height - 2)) * IN_BYTES_PER_QUAD.toLong()
        val rawSize = unpaddedCapacity - padding
        val expectedRoot = bytes.copyOfRange(p5 + 1, p5 + 33)

        return ParsedPieceCidV2(
            cid = pieceCid,
            rawSize = rawSize,
            padding = padding,
            treeHeight = height,
            expectedRoot = expectedRoot,
        )
    }

    internal fun parsePieceCidV2OrNull(pieceCid: String): ParsedPieceCidV2? =
        try {
            parsePieceCidV2(pieceCid)
        } catch (_: PieceVerificationException) {
            null
        }

    /** Compute the canonical base32lower FRC-0069 PieceCIDv2 for [data]. */
    fun computePieceCidV2(data: ByteArray): String {
        val hasher = PieceTreeHasher()
        hasher.update(data, 0, data.size)
        return hasher.finishCidV2()
    }

    /** Verify [data] against [pieceCid] or throw a [PieceVerificationException] subtype. */
    fun verifyBytes(pieceCid: String, data: ByteArray) {
        val parsed = parsePieceCidV2(pieceCid)
        if (data.size.toLong() != parsed.rawSize) {
            throw PieceIntegrityMismatchException(
                "Piece size mismatch for ${parsed.cid}: got ${data.size} bytes, expected ${parsed.rawSize}",
            )
        }
        val hasher = PieceTreeHasher()
        hasher.update(data, 0, data.size)
        val actualRoot = hasher.finishRoot(parsed.treeHeight)
        if (!actualRoot.contentEquals(parsed.expectedRoot)) {
            throw PieceIntegrityMismatchException(
                "PieceCIDv2 Merkle root mismatch for ${parsed.cid}",
            )
        }
    }

    /** Stream and verify [input] against [pieceCid] without buffering the payload in memory. */
    fun verifyStream(pieceCid: String, input: InputStream) {
        val parsed = parsePieceCidV2(pieceCid)
        verifyStream(parsed, input)
    }

    internal fun verifyStream(parsed: ParsedPieceCidV2, input: InputStream) {
        val hasher = PieceTreeHasher()
        val buf = ByteArray(64 * 1024)
        while (true) {
            val n = input.read(buf)
            if (n < 0) break
            if (n > 0) {
                if (hasher.totalBytes + n > parsed.rawSize) {
                    throw PieceIntegrityMismatchException(
                        "Stream exceeded expected piece size (${parsed.rawSize} bytes) for ${parsed.cid}",
                    )
                }
                hasher.update(buf, 0, n)
            }
        }
        verifyHasherResult(parsed, hasher)
    }

    internal fun verifyFile(parsed: ParsedPieceCidV2, file: File) {
        if (file.length() != parsed.rawSize) {
            throw PieceIntegrityMismatchException(
                "File length mismatch for ${parsed.cid}: got ${file.length()} bytes, expected ${parsed.rawSize}",
            )
        }
        file.inputStream().use { verifyStream(parsed, it) }
    }

    internal fun verifyHasherResult(parsed: ParsedPieceCidV2, hasher: PieceTreeHasher) {
        if (hasher.totalBytes != parsed.rawSize) {
            throw PieceIntegrityMismatchException(
                "Piece byte count mismatch for ${parsed.cid}: got ${hasher.totalBytes} bytes, expected ${parsed.rawSize}",
            )
        }
        val actualRoot = hasher.finishRoot(parsed.treeHeight)
        if (!actualRoot.contentEquals(parsed.expectedRoot)) {
            throw PieceIntegrityMismatchException(
                "PieceCIDv2 Merkle root mismatch for ${parsed.cid}",
            )
        }
    }

    /**
     * Compute the exact Fr32 binary Merkle subtree root of height [subtreeHeight] (`>= 2`) for an
     * aligned raw block of up to `127 * 2^(subtreeHeight - 2)` bytes (zero-padded if shorter, e.g.
     * on the final logical block of a piece).
     */
    internal fun computeAlignedSubtreeRoot(
        rawBlock: ByteArray,
        offset: Int,
        length: Int,
        subtreeHeight: Int,
    ): ByteArray {
        require(subtreeHeight in MIN_TREE_HEIGHT..MAX_SUPPORTED_TREE_HEIGHT) {
            "Invalid subtreeHeight: $subtreeHeight"
        }
        val capacity = (1L shl (subtreeHeight - 2)) * IN_BYTES_PER_QUAD.toLong()
        require(length >= 0 && length.toLong() <= capacity) {
            "Block length $length exceeds subtree capacity $capacity for height $subtreeHeight"
        }
        val hasher = PieceTreeHasher()
        hasher.update(rawBlock, offset, length)
        return hasher.finishRoot(subtreeHeight)
    }

    /** `sha256_trunc254(left || right)` for combining two 32-byte sibling subtree roots. */
    internal fun hashPair(left: ByteArray, right: ByteArray): ByteArray {
        require(left.size == NODE_BYTES && right.size == NODE_BYTES)
        val md = MessageDigest.getInstance("SHA-256")
        md.update(left, 0, NODE_BYTES)
        md.update(right, 0, NODE_BYTES)
        val out = md.digest()
        out[31] = (out[31].toInt() and 0x3F).toByte()
        return out
    }

    // ------------------------------------------------------------------ CID / varint codecs

    internal fun encodePieceCidV2(padding: Long, height: Int, root: ByteArray): String {
        require(root.size == NODE_BYTES)
        val padVarint = encodeUnsignedVarint(padding)
        val digestLen = padVarint.size + 1 + NODE_BYTES
        val mhCodeVarint = encodeUnsignedVarint(PIECE_V2_MULTIHASH)
        val mhLenVarint = encodeUnsignedVarint(digestLen.toLong())

        val cidBytes = ByteArray(2 + mhCodeVarint.size + mhLenVarint.size + digestLen)
        var pos = 0
        cidBytes[pos++] = CID_V1.toByte()
        cidBytes[pos++] = RAW_CODEC.toByte()
        System.arraycopy(mhCodeVarint, 0, cidBytes, pos, mhCodeVarint.size)
        pos += mhCodeVarint.size
        System.arraycopy(mhLenVarint, 0, cidBytes, pos, mhLenVarint.size)
        pos += mhLenVarint.size
        System.arraycopy(padVarint, 0, cidBytes, pos, padVarint.size)
        pos += padVarint.size
        cidBytes[pos++] = height.toByte()
        System.arraycopy(root, 0, cidBytes, pos, NODE_BYTES)

        return "b" + encodeBase32Lower(cidBytes)
    }

    private fun decodeMultibaseCidBytes(cid: String): ByteArray {
        if (cid.length < 2) throw MalformedPieceCidException("CID too short: '$cid'")
        val body = cid.substring(1)
        return when (val prefix = cid[0]) {
            'b' -> decodeBase32Strict(body, lowercase = true)
                ?: throw MalformedPieceCidException("Invalid base32lower multibase in '$cid'")
            'B' -> decodeBase32Strict(body, lowercase = false)
                ?: throw MalformedPieceCidException("Invalid base32upper multibase in '$cid'")
            'f' -> decodeHexStrict(body, lowercase = true)
                ?: throw MalformedPieceCidException("Invalid base16lower multibase in '$cid'")
            'F' -> decodeHexStrict(body, lowercase = false)
                ?: throw MalformedPieceCidException("Invalid base16upper multibase in '$cid'")
            'z' -> decodeBase58BtcOrNull(body)
                ?: throw MalformedPieceCidException("Invalid base58btc multibase in '$cid'")
            else -> throw MalformedPieceCidException("Unsupported or invalid multibase prefix '$prefix' in '$cid'")
        }
    }

    /**
     * Reads a minimally-encoded unsigned varint per the multiformats `unsigned-varint` spec
     * (max 9 bytes = 63 bits, rejecting overlong encodings with redundant trailing `0x00`).
     */
    internal fun readMinimalUnsignedVarint(data: ByteArray, offset: Int): Pair<Long, Int>? {
        var value = 0L
        var shift = 0
        var pos = offset
        while (pos < data.size && pos - offset < 9) {
            val b = data[pos++].toInt() and 0xFF
            if ((b and 0x80) == 0) {
                // Reject non-minimal encoding: a multi-byte varint whose final byte is 0x00.
                if (pos - offset > 1 && b == 0) return null
                value = value or (b.toLong() shl shift)
                return value to pos
            }
            value = value or ((b and 0x7F).toLong() shl shift)
            shift += 7
        }
        return null
    }

    private fun encodeUnsignedVarint(v: Long): ByteArray {
        require(v >= 0L)
        var tmp = v
        val buf = ByteArray(10)
        var pos = 0
        while (tmp >= 0x80L) {
            buf[pos++] = ((tmp.toInt() and 0x7F) or 0x80).toByte()
            tmp = tmp ushr 7
        }
        buf[pos++] = tmp.toByte()
        return buf.copyOf(pos)
    }

    private fun decodeBase32Strict(input: String, lowercase: Boolean): ByteArray? {
        if (input.isEmpty()) return null
        val remChars = input.length % 8
        if (remChars == 1 || remChars == 3 || remChars == 6) return null

        val out = ByteArray((input.length * 5) / 8)
        var buffer = 0
        var bitsLeft = 0
        var outPos = 0
        for (ch in input) {
            val v = when {
                lowercase && ch in 'a'..'z' -> ch - 'a'
                !lowercase && ch in 'A'..'Z' -> ch - 'A'
                ch in '2'..'7' -> ch - '2' + 26
                else -> return null
            }
            buffer = (buffer shl 5) or v
            bitsLeft += 5
            if (bitsLeft >= 8) {
                bitsLeft -= 8
                out[outPos++] = ((buffer ushr bitsLeft) and 0xFF).toByte()
            }
        }
        // RFC 4648 canonical check: any leftover padding bits must be zero.
        if (bitsLeft > 0 && (buffer and ((1 shl bitsLeft) - 1)) != 0) return null
        return out
    }

    private fun encodeBase32Lower(bytes: ByteArray): String {
        if (bytes.isEmpty()) return ""
        val sb = StringBuilder((bytes.size * 8 + 4) / 5)
        var buffer = 0
        var bitsLeft = 0
        for (b in bytes) {
            buffer = (buffer shl 8) or (b.toInt() and 0xFF)
            bitsLeft += 8
            while (bitsLeft >= 5) {
                bitsLeft -= 5
                sb.append(BASE32_ALPHABET[(buffer ushr bitsLeft) and 0x1F])
            }
        }
        if (bitsLeft > 0) {
            sb.append(BASE32_ALPHABET[(buffer shl (5 - bitsLeft)) and 0x1F])
        }
        return sb.toString()
    }

    private fun decodeHexStrict(input: String, lowercase: Boolean): ByteArray? {
        if (input.isEmpty() || input.length % 2 != 0) return null
        val out = ByteArray(input.length / 2)
        for (i in out.indices) {
            val hi = hexDigit(input[i * 2], lowercase) ?: return null
            val lo = hexDigit(input[i * 2 + 1], lowercase) ?: return null
            out[i] = ((hi shl 4) or lo).toByte()
        }
        return out
    }

    private fun hexDigit(ch: Char, lowercase: Boolean): Int? = when {
        ch in '0'..'9' -> ch - '0'
        lowercase && ch in 'a'..'f' -> ch - 'a' + 10
        !lowercase && ch in 'A'..'F' -> ch - 'A' + 10
        else -> null
    }

    private fun decodeBase58BtcOrNull(input: String): ByteArray? {
        if (input.isEmpty()) return null
        var leadingZeros = 0
        while (leadingZeros < input.length && input[leadingZeros] == '1') {
            leadingZeros++
        }
        var num = BigInteger.ZERO
        val base = BigInteger.valueOf(58L)
        for (i in leadingZeros until input.length) {
            val digit = BASE58_ALPHABET.indexOf(input[i])
            if (digit < 0) return null
            num = num.multiply(base).add(BigInteger.valueOf(digit.toLong()))
        }
        val numBytes = if (num == BigInteger.ZERO) ByteArray(0) else {
            val raw = num.toByteArray()
            if (raw.isNotEmpty() && raw[0] == 0.toByte()) raw.copyOfRange(1, raw.size) else raw
        }
        val out = ByteArray(leadingZeros + numBytes.size)
        System.arraycopy(numBytes, 0, out, leadingZeros, numBytes.size)
        return out
    }
}

/**
 * Streaming, zero-inner-loop-allocation Fr32 + `sha256-trunc254` binary Merkle tree builder.
 *
 * Consumes arbitrary byte chunks, expands every 127-byte raw quad into four 32-byte Fr32 leaves,
 * folds completed subtree pairs incrementally using a fixed-height stack, and pads missing right
 * subtrees in `O(treeHeight)` via precomputed zero-subtree hashes.
 */
internal class PieceTreeHasher {
    private val sha256: MessageDigest = MessageDigest.getInstance("SHA-256")
    private val quadBuf = ByteArray(127)
    private var quadFill = 0

    private val paddedQuad = ByteArray(128)
    private val scratchNode = ByteArray(32)
    private val stack = Array(58) { ByteArray(32) }
    private var leafCount: Long = 0L

    var totalBytes: Long = 0L
        private set

    fun update(buf: ByteArray, offset: Int, length: Int) {
        var pos = offset
        var rem = length
        totalBytes += length.toLong()

        if (quadFill > 0 && rem > 0) {
            val take = minOf(127 - quadFill, rem)
            System.arraycopy(buf, pos, quadBuf, quadFill, take)
            quadFill += take
            pos += take
            rem -= take
            if (quadFill == 127) {
                processFullQuad(quadBuf, 0)
                quadFill = 0
            }
        }

        while (rem >= 127) {
            processFullQuad(buf, pos)
            pos += 127
            rem -= 127
        }

        if (rem > 0) {
            System.arraycopy(buf, pos, quadBuf, 0, rem)
            quadFill = rem
        }
    }

    /** Compute the root for [targetHeight] without mutating future state irreversibly (one-shot finish). */
    fun finishRoot(targetHeight: Int): ByteArray {
        require(targetHeight >= 2) { "targetHeight must be >= 2" }
        // Flush any partial trailing 127-byte quad padded with zeros.
        if (quadFill > 0) {
            quadBuf.fill(0, quadFill, 127)
            processFullQuad(quadBuf, 0)
            quadFill = 0
        }

        if (leafCount == 0L) {
            return PieceCidVerifier.zeroTreeHash(targetHeight)
        }

        val maxLeaves = 1L shl targetHeight
        require(leafCount <= maxLeaves) {
            "Accumulated leaves ($leafCount) exceed capacity ($maxLeaves) for height $targetHeight"
        }

        if (leafCount == maxLeaves) {
            return stack[targetHeight].copyOf()
        }

        val lowestLvl = java.lang.Long.numberOfTrailingZeros(leafCount)
        val cur = ByteArray(32)
        System.arraycopy(stack[lowestLvl], 0, cur, 0, 32)
        val mask = leafCount xor (1L shl lowestLvl)

        // First step merges `cur` (left child) with a missing zero right sibling at `lowestLvl`.
        hashInto(cur, PieceCidVerifier.zeroTreeHash(lowestLvl), cur)

        for (h in (lowestLvl + 1) until targetHeight) {
            if ((mask and (1L shl h)) != 0L) {
                hashInto(stack[h], cur, cur)
            } else {
                hashInto(cur, PieceCidVerifier.zeroTreeHash(h), cur)
            }
        }
        return cur
    }

    /** Minimal FRC-0069 tree height and PieceCIDv2 string for the bytes written so far. */
    fun finishCidV2(): String {
        var h = 2
        while ((1L shl (h - 2)) * 127L < totalBytes) {
            h++
        }
        val capacity = (1L shl (h - 2)) * 127L
        val padding = capacity - totalBytes
        val root = finishRoot(h)
        return PieceCidVerifier.encodePieceCidV2(padding, h, root)
    }

    private fun processFullQuad(src: ByteArray, off: Int) {
        expandFr32Quad(src, off, paddedQuad)
        // 4 leaves -> 2 height-1 nodes -> 1 height-2 node, cutting stack merges by 4x.
        hashLeavesToHeight2(paddedQuad, scratchNode)
        pushHeight2Node(scratchNode)
    }

    /**
     * Expands 127 raw bytes (`1016` bits) into four 254-bit Fr32 elements (`128` bytes),
     * clearing the top 2 bits of bytes 31, 63, 95, and 127.
     */
    private fun expandFr32Quad(src: ByteArray, off: Int, dst128: ByteArray) {
        // Element 0: src[0..30], low 6 bits of src[31]
        System.arraycopy(src, off, dst128, 0, 31)
        dst128[31] = (src[off + 31].toInt() and 0x3F).toByte()

        // Element 1: high 2 bits of src[31] + src[32..62] + low 4 bits of src[63]
        for (j in 0 until 31) {
            val prev = src[off + 31 + j].toInt() and 0xFF
            val next = src[off + 32 + j].toInt() and 0xFF
            dst128[32 + j] = ((prev ushr 6) or (next shl 2)).toByte()
        }
        dst128[63] = (((src[off + 62].toInt() and 0xFF) ushr 6) or ((src[off + 63].toInt() and 0x0F) shl 2)).toByte()

        // Element 2: high 4 bits of src[63] + src[64..94] + low 2 bits of src[95]
        for (j in 0 until 31) {
            val prev = src[off + 63 + j].toInt() and 0xFF
            val next = src[off + 64 + j].toInt() and 0xFF
            dst128[64 + j] = ((prev ushr 4) or (next shl 4)).toByte()
        }
        dst128[95] = (((src[off + 94].toInt() and 0xFF) ushr 4) or ((src[off + 95].toInt() and 0x03) shl 4)).toByte()

        // Element 3: high 6 bits of src[95] + src[96..126]
        for (j in 0 until 31) {
            val prev = src[off + 95 + j].toInt() and 0xFF
            val next = src[off + 96 + j].toInt() and 0xFF
            dst128[96 + j] = ((prev ushr 2) or (next shl 6)).toByte()
        }
        dst128[127] = ((src[off + 126].toInt() and 0xFF) ushr 2).toByte()
    }

    private fun hashLeavesToHeight2(q128: ByteArray, out32: ByteArray) {
        sha256.reset()
        sha256.update(q128, 0, 64)
        val left = stack[0] // temporary scratch slot (height 0 & 1 are never occupied since we push at height 2)
        sha256.digest(left, 0, 32)
        left[31] = (left[31].toInt() and 0x3F).toByte()

        sha256.reset()
        sha256.update(q128, 64, 64)
        val right = stack[1]
        sha256.digest(right, 0, 32)
        right[31] = (right[31].toInt() and 0x3F).toByte()

        hashInto(left, right, out32)
    }

    private fun pushHeight2Node(node: ByteArray) {
        var lvl = 2
        while ((leafCount and (1L shl lvl)) != 0L) {
            hashInto(stack[lvl], node, node)
            lvl++
        }
        System.arraycopy(node, 0, stack[lvl], 0, 32)
        leafCount += 4L
    }

    private fun hashInto(left: ByteArray, right: ByteArray, dst: ByteArray) {
        sha256.reset()
        sha256.update(left, 0, 32)
        sha256.update(right, 0, 32)
        sha256.digest(dst, 0, 32)
        dst[31] = (dst[31].toInt() and 0x3F).toByte()
    }
}

/** Pass-through [OutputStream] that feeds [hasher] inline while writing bytes to disk. */
internal class VerifyingOutputStream(
    private val delegate: OutputStream,
    val hasher: PieceTreeHasher = PieceTreeHasher(),
) : OutputStream() {
    private val oneByte = ByteArray(1)

    override fun write(b: Int) {
        oneByte[0] = b.toByte()
        write(oneByte, 0, 1)
    }

    override fun write(b: ByteArray, off: Int, len: Int) {
        if (len <= 0) return
        delegate.write(b, off, len)
        hasher.update(b, off, len)
    }

    override fun flush() = delegate.flush()
    override fun close() = delegate.close()
}
