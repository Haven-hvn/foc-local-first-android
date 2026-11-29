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
    val contentEncoding = response.header("Content-Encoding")?.trim()?.lowercase()
    if (contentEncoding != null && contentEncoding != "identity") {
        return "unexpected Content-Encoding ($contentEncoding)"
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
 * Validates HTTP responses for byte-range piece requests (`Range: bytes=start-end`).
 *
 * When a non-full sub-range was requested (`expectedStart > 0` or `expectedEndInclusive < expectedTotal - 1`),
 * a `200 OK` full-body fallback MUST be rejected immediately so byte `0` of the representation
 * is never written at `expectedStart`.
 */
internal fun validatePieceRangeHeaders(
    response: Response,
    pieceCid: String,
    expectedStart: Long,
    expectedEndInclusive: Long,
    expectedTotal: Long,
): String? {
    require(expectedStart >= 0L && expectedEndInclusive >= expectedStart && expectedTotal > expectedEndInclusive) {
        "Invalid expected range [$expectedStart..$expectedEndInclusive]/$expectedTotal"
    }
    val contentType = response.header("Content-Type")
    if (isRejectedPieceContentType(contentType)) {
        return "unexpected Content-Type ($contentType)"
    }
    val contentEncoding = response.header("Content-Encoding")?.trim()?.lowercase()
    if (contentEncoding != null && contentEncoding != "identity") {
        return "unexpected Content-Encoding ($contentEncoding)"
    }

    val cidSize = pieceCidV2RawSize(pieceCid)
    if (cidSize != null && cidSize != expectedTotal) {
        return "expectedTotal ($expectedTotal) disagrees with PieceCIDv2 size ($cidSize)"
    }

    val isFullObjectRange = expectedStart == 0L && expectedEndInclusive == expectedTotal - 1L
    if (response.code == 200) {
        if (!isFullObjectRange) {
            return "unexpected 200 OK for sub-range [$expectedStart-$expectedEndInclusive] (expected 206 Partial Content)"
        }
        val contentLength = response.header("Content-Length")?.trim()?.toLongOrNull()
        if (contentLength != null && contentLength >= 0L && contentLength != expectedTotal) {
            return "Content-Length mismatch (got $contentLength, expected $expectedTotal)"
        }
        return null
    }

    if (response.code != 206) {
        return "expected 206 Partial Content, got ${response.code}"
    }

    val contentRange = response.header("Content-Range")?.trim()
        ?: return "missing Content-Range on 206 response"
    val parsed = parseContentRangeHeader(contentRange)
        ?: return "malformed Content-Range ($contentRange)"

    if (parsed.start != expectedStart || parsed.endInclusive != expectedEndInclusive) {
        return "Content-Range offset mismatch (got ${parsed.start}-${parsed.endInclusive}, expected $expectedStart-$expectedEndInclusive)"
    }
    if (parsed.total != null && parsed.total != expectedTotal) {
        return "Content-Range total mismatch (got ${parsed.total}, expected $expectedTotal)"
    }

    val expectedRangeLen = expectedEndInclusive - expectedStart + 1L
    val contentLength = response.header("Content-Length")?.trim()?.toLongOrNull()
    if (contentLength != null && contentLength >= 0L && contentLength != expectedRangeLen) {
        return "206 Content-Length mismatch (got $contentLength, expected $expectedRangeLen)"
    }
    return null
}

internal data class ParsedContentRange(
    val start: Long,
    val endInclusive: Long,
    val total: Long?,
)

private val CONTENT_RANGE_REGEX = Regex("""^bytes\s+(\d+)-(\d+)/(\*|\d+)$""", RegexOption.IGNORE_CASE)

internal fun parseContentRangeHeader(header: String): ParsedContentRange? {
    val match = CONTENT_RANGE_REGEX.matchEntire(header.trim()) ?: return null
    val start = match.groupValues[1].toLongOrNull() ?: return null
    val end = match.groupValues[2].toLongOrNull() ?: return null
    if (end < start) return null
    val totalRaw = match.groupValues[3]
    val total = if (totalRaw == "*") null else totalRaw.toLongOrNull() ?: return null
    if (total != null && end >= total) return null
    return ParsedContentRange(start = start, endInclusive = end, total = total)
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
 * (`CIDv1`, codec `0x55` raw, multihash `0x1011` `fr32-sha256-trunc254-padbintree`)
 * enforcing all FRC-0069 minimal-varint and minimal-height validity rules.
 *
 * Returns `null` for non-PieceCIDv2 strings so callers reading HTTP headers alone
 * can distinguish size-carrying v2 CIDs from non-v2 identifiers; cryptographic
 * verification fail-closed policy is enforced separately by [PieceCidVerifier].
 */
internal fun pieceCidV2RawSize(pieceCid: String): Long? =
    PieceCidVerifier.parsePieceCidV2OrNull(pieceCid)?.rawSize
