package cloud.filecoin.foc.cache

import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test

class PieceResponseValidationTest {

    // Real 350,787,073-byte PieceCIDv2 (height=24, padding=181,889,535 -> 2^22 * 127 - padding).
    private val realPieceCidV2 =
        "bafkzcibf77j52vqyojxnzfkmak5jozsa6kabjbx6hhgos35upvqk7jfdpnbc7eayjq2q"
    private val realPieceSize = 350_787_073L

    @Test
    fun `pieceCidV2RawSize decodes real PieceCIDv2`() {
        assertEquals(realPieceSize, pieceCidV2RawSize(realPieceCidV2))
    }

    @Test
    fun `pieceCidV2RawSize returns null for non-PieceCIDv2`() {
        assertNull(pieceCidV2RawSize("bafk-test-1"))
        assertNull(pieceCidV2RawSize("baga6ea4seaqtest"))
        assertNull(pieceCidV2RawSize(""))
    }

    @Test
    fun `isRejectedPieceContentType rejects web and error media types`() {
        assertTrue(isRejectedPieceContentType("text/html"))
        assertTrue(isRejectedPieceContentType("text/html; charset=utf-8"))
        assertTrue(isRejectedPieceContentType("TEXT/HTML; charset=UTF-8"))
        assertTrue(isRejectedPieceContentType("text/plain"))
        assertTrue(isRejectedPieceContentType("application/json"))
        assertTrue(isRejectedPieceContentType("application/xml"))
        assertTrue(isRejectedPieceContentType("application/xhtml+xml"))
    }

    @Test
    fun `isRejectedPieceContentType allows binary piece types and missing header`() {
        assertFalse(isRejectedPieceContentType(null))
        assertFalse(isRejectedPieceContentType("application/octet-stream"))
        assertFalse(isRejectedPieceContentType("application/vnd.ipld.car"))
        assertFalse(isRejectedPieceContentType("application/vnd.ipld.raw"))
    }

    @Test
    fun `validatePieceResponseHeaders rejects HTML 200 and wrong Content-Length`() {
        val htmlResp = fakeResponse(200, "text/html; charset=utf-8", "77081")
        assertNotNull(validatePieceResponseHeaders(htmlResp, realPieceCidV2))

        val wrongSizeResp = fakeResponse(200, "application/octet-stream", "77081")
        assertNotNull(validatePieceResponseHeaders(wrongSizeResp, realPieceCidV2))

        val non2xxResp = fakeResponse(404, "application/octet-stream", null)
        assertNotNull(validatePieceResponseHeaders(non2xxResp, realPieceCidV2))
    }

    @Test
    fun `validatePieceResponseHeaders accepts matching binary response`() {
        val validResp = fakeResponse(200, "application/octet-stream", realPieceSize.toString())
        assertNull(validatePieceResponseHeaders(validResp, realPieceCidV2))

        val noLenResp = fakeResponse(200, null, null)
        assertNull(validatePieceResponseHeaders(noLenResp, realPieceCidV2))

        val syntheticCidResp = fakeResponse(200, "application/octet-stream", "1234")
        assertNull(validatePieceResponseHeaders(syntheticCidResp, "bafk-test-1"))
    }

    private fun fakeResponse(code: Int, contentType: String?, contentLength: String?): Response {
        val builder = Response.Builder()
            .request(Request.Builder().url("https://sp.example.com/piece/test").build())
            .protocol(Protocol.HTTP_1_1)
            .code(code)
            .message(if (code in 200..299) "OK" else "ERR")
        if (contentType != null) builder.header("Content-Type", contentType)
        if (contentLength != null) builder.header("Content-Length", contentLength)
        return builder.build()
    }
}
