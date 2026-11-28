package cloud.filecoin.foc.cache

import okhttp3.Response

/**
 * Validates HTTP responses from PDP `/piece/{pieceCid}` endpoints before accepting
 * a provider in HEAD probes or streaming its body in GET fetches.
 *
 * Misconfigured storage providers, parked domains, and reverse proxies sometimes
 * answer arbitrary `/piece/<cid>` paths with HTTP 200 `text/html` (or an error body)
 * in milliseconds — winning both the HEAD probe and the hedged GET race ahead of
 * the real SP. Checking `Content-Type` and the exact raw byte length encoded in
 * PieceCIDv2 rejects those responses before they poison the cache.
 */
internal fun validatePieceResponseHeaders(response: Response, pieceCid: String): String? {
    if (!response.isSuccessful) {
        return "non-2xx (${response.code})"
    }
    val contentType = response.header("Content-Type")
    if (isRejectedPieceContentType(contentType)) {
        return "unexpected Content-Type ($contentType)"
    }
    val expectedSize = pieceCidV2RawSize(pieceCid)
    if (expectedSize != null) {
        val contentLength = response.header("Content-Length")?.trim()?.toLongOrNull()
        if (contentLength != null && contentLength >= 0L && contentLength != expectedSize) {
            return "Content-Length mismatch (got $contentLength, expected $expectedSize)"
        }
    }
    return null
}

/**
 * True when [contentTypeHeader] is clearly a web/error document rather than a raw
 * Filecoin piece or CAR stream. Absent headers are allowed because some raw HTTP
 * servers omit `Content-Type`.
 */
internal fun isRejectedPieceContentType(contentTypeHeader: String?): Boolean {
    val mediaType = contentTypeHeader?.substringBefore(';')?.trim()?.lowercase() ?: return false
    return mediaType in REJECTED_MEDIA_TYPES
}

private val REJECTED_MEDIA_TYPES = setOf(
    "text/html",
    "text/plain",
    "text/xml",
    "application/xhtml+xml",
    "application/json",
    "application/xml",
)

/**
 * Decodes the exact unpadded payload byte length from a Filecoin PieceCIDv2
 * (`CIDv1`, codec `0x55` raw, multihash `0x1011` `fr32-sha256-trunc254-padbintree`).
 *
 * Returns `null` for non-PieceCIDv2 strings (e.g. legacy CommP or test fixtures)
 * so callers fail open on size validation when the CID does not carry a size.
 */
internal fun pieceCidV2RawSize(pieceCid: String): Long? {
    if (pieceCid.length < 10 || !pieceCid.startsWith('b')) return null
    val bytes = decodeBase32Lower(pieceCid.substring(1)) ?: return null

    var pos = 0
    val (version, p1) = readUnsignedVarint(bytes, pos) ?: return null
    if (version != 1L) return null
    pos = p1

    val (codec, p2) = readUnsignedVarint(bytes, pos) ?: return null
    if (codec != RAW_CODEC) return null
    pos = p2

    val (mhCode, p3) = readUnsignedVarint(bytes, pos) ?: return null
    if (mhCode != PIECE_V2_MULTIHASH_CODE) return null
    pos = p3

    val (mhLen, p4) = readUnsignedVarint(bytes, pos) ?: return null
    pos = p4
    if (mhLen < 34L || pos + mhLen.toInt() != bytes.size) return null

    val (padding, p5) = readUnsignedVarint(bytes, pos) ?: return null
    pos = p5
    if (pos >= bytes.size) return null

    val height = bytes[pos++].toInt() and 0xFF
    // Remaining bytes must be the 32-byte CommP root digest.
    if (bytes.size - pos != 32) return null
    if (height < 2 || height > 56) return null

    val paddedSize = 32L shl height
    val unpaddedCapacity = (paddedSize / 128L) * 127L
    val rawSize = unpaddedCapacity - padding
    return rawSize.takeIf { it >= 0L }
}

private const val RAW_CODEC = 0x55L
private const val PIECE_V2_MULTIHASH_CODE = 0x1011L

private fun readUnsignedVarint(data: ByteArray, offset: Int): Pair<Long, Int>? {
    var value = 0L
    var shift = 0
    var pos = offset
    while (pos < data.size && pos - offset < 10) {
        val b = data[pos++].toInt() and 0xFF
        value = value or ((b and 0x7F).toLong() shl shift)
        if ((b and 0x80) == 0) return value to pos
        shift += 7
    }
    return null
}

private fun decodeBase32Lower(input: String): ByteArray? {
    if (input.isEmpty()) return null
    val out = ByteArray((input.length * 5) / 8)
    var buffer = 0
    var bitsLeft = 0
    var outPos = 0
    for (ch in input) {
        val v = when (ch) {
            in 'a'..'z' -> ch - 'a'
            in 'A'..'Z' -> ch - 'A'
            in '2'..'7' -> ch - '2' + 26
            '=' -> continue
            else -> return null
        }
        buffer = (buffer shl 5) or v
        bitsLeft += 5
        if (bitsLeft >= 8) {
            bitsLeft -= 8
            if (outPos >= out.size) return null
            out[outPos++] = ((buffer ushr bitsLeft) and 0xFF).toByte()
        }
    }
    return if (outPos == out.size) out else out.copyOf(outPos)
}
