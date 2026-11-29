package cloud.filecoin.foc.cache

import okhttp3.Protocol
import okhttp3.Request
import okhttp3.Response
import org.junit.Assert.assertArrayEquals
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertThrows
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.ByteArrayInputStream

/**
 * Conformance and boundary tests for [PieceCidVerifier] and ranged header validation.
 *
 * Includes fixed, independently specified vectors from FRC-0069
 * (https://github.com/filecoin-project/FIPs/blob/master/FRCs/frc-0069.md) so a shared
 * bug between fixture generation and verification cannot mask a broken implementation.
 */
class PieceCidVerifierTest {

    // ------------------------------------------------------------------ FRC-0069 official vectors

    @Test
    fun `frc-0069 official zero-byte payload vector`() {
        val expected = "bafkzcibcp4bdomn3tgwgrh3g532zopskstnbrd2n3sxfqbze7rxt7vqn7veigmy"
        val data = ByteArray(0)

        assertEquals(expected, PieceCidVerifier.computePieceCidV2(data))
        val parsed = PieceCidVerifier.parsePieceCidV2(expected)
        assertEquals(0L, parsed.rawSize)
        assertEquals(127L, parsed.padding)
        assertEquals(2, parsed.treeHeight)
        PieceCidVerifier.verifyBytes(expected, data)
    }

    @Test
    fun `frc-0069 official 1, 64, and 65 byte payloads of 0x01`() {
        val cases = listOf(
            Triple(1, 126L, "bafkzcibcpyba3vw24qoc65kvaeuvst5witskqqwpv6zrniwvsmq6hch6qsq6yly"),
            Triple(64, 63L, "bafkzcibch4beda6pru25m2g5kbvsnsj3za7le45vcauwicz2wsmjs43q3dajkpy"),
            Triple(65, 62L, "bafkzcibchybkmpf2ifpzvzxjq4hxunlb6hsgyy4tladusdjlvykymhwpdifkkny"),
        )
        for ((len, expectedPadding, expectedCid) in cases) {
            val payload = ByteArray(len) { 1 }
            assertEquals("len=$len", expectedCid, PieceCidVerifier.computePieceCidV2(payload))
            val parsed = PieceCidVerifier.parsePieceCidV2(expectedCid)
            assertEquals(len.toLong(), parsed.rawSize)
            assertEquals(expectedPadding, parsed.padding)
            assertEquals(2, parsed.treeHeight)
            PieceCidVerifier.verifyBytes(expectedCid, payload)
        }
    }

    @Test
    fun `frc-0069 official 127 and 128 zero-byte boundary vectors`() {
        val cid127 = "bafkzcibcaabdomn3tgwgrh3g532zopskstnbrd2n3sxfqbze7rxt7vqn7veigmy"
        val data127 = ByteArray(127)
        assertEquals(cid127, PieceCidVerifier.computePieceCidV2(data127))
        val p127 = PieceCidVerifier.parsePieceCidV2(cid127)
        assertEquals(127L, p127.rawSize)
        assertEquals(0L, p127.padding)
        assertEquals(2, p127.treeHeight)
        PieceCidVerifier.verifyBytes(cid127, data127)

        val cid128 = "bafkzcibcpybwiktap34inmaex4wbs6cghlq5i2j2yd2bb2zndn5ep7ralzphkdy"
        val data128 = ByteArray(128)
        assertEquals(cid128, PieceCidVerifier.computePieceCidV2(data128))
        val p128 = PieceCidVerifier.parsePieceCidV2(cid128)
        assertEquals(128L, p128.rawSize)
        assertEquals(126L, p128.padding)
        assertEquals(3, p128.treeHeight)
        PieceCidVerifier.verifyBytes(cid128, data128)
    }

    @Test
    fun `frc-0069 official multi-quad 508, 512, 513, and 1016 byte vectors and base16 multibase`() {
        val base508 = ByteArray(127 * 4) { idx -> (idx / 127).toByte() }
        val cid508 = "bafkzcibcaaces3nobte6ezpp4wqan2age2s5yxcatzotcvobhgcmv5wi2xh5mbi"
        val hex508 = "f01559120220004496dae0cc9e265efe5a006e80626a5dc5c409e5d3155c13984caf6c8d5cfd605"

        assertEquals(cid508, PieceCidVerifier.computePieceCidV2(base508))
        PieceCidVerifier.verifyBytes(cid508, base508)
        PieceCidVerifier.verifyBytes(hex508, base508)

        val data1016 = base508 + ByteArray(127 * 4)
        val cid1016 = "bafkzcibcaac542av3szurbbscwuu3zjssvfwbpsvbjf6y3tukvlgl2nf5rha6pa"
        assertEquals(cid1016, PieceCidVerifier.computePieceCidV2(data1016))
        PieceCidVerifier.verifyBytes(cid1016, data1016)

        val data512 = base508 + ByteArray(4)
        val cid512 = "bafkzcibd7abqlxticxolgseegik2stpfgkkuwyf6kufex3doorkvmzpjuxwe4dz4"
        assertEquals(cid512, PieceCidVerifier.computePieceCidV2(data512))
        val p512 = PieceCidVerifier.parsePieceCidV2(cid512)
        assertEquals(512L, p512.rawSize)
        assertEquals(504L, p512.padding)
        assertEquals(5, p512.treeHeight)
        PieceCidVerifier.verifyBytes(cid512, data512)

        val data513 = base508 + ByteArray(5)
        val cid513 = "bafkzcibd64bqlxticxolgseegik2stpfgkkuwyf6kufex3doorkvmzpjuxwe4dz4"
        assertEquals(cid513, PieceCidVerifier.computePieceCidV2(data513))
        val p513 = PieceCidVerifier.parsePieceCidV2(cid513)
        assertEquals(513L, p513.rawSize)
        assertEquals(503L, p513.padding)
        assertEquals(5, p513.treeHeight)
        PieceCidVerifier.verifyBytes(cid513, data513)
    }

    @Test
    fun `frc-0069 official 32 GiB and 64 GiB zero-piece roots match precomputed zero subtrees`() {
        val cid32GiB = "bafkzcibcaapao7s73y24kcutaosvacpdjgfe5pw76ooefnyqw4ynr3d2y6x2mpq"
        val p32 = PieceCidVerifier.parsePieceCidV2(cid32GiB)
        assertEquals(30, p32.treeHeight)
        assertEquals(0L, p32.padding)
        assertArrayEquals(PieceCidVerifier.zeroTreeHash(30), p32.expectedRoot)

        val cid64GiB = "bafkzcibcaap6mqafu276g53zko4k23xzh4h4uecjwicbmvhsuqi7o4bhthhm4aq"
        val p64 = PieceCidVerifier.parsePieceCidV2(cid64GiB)
        assertEquals(31, p64.treeHeight)
        assertEquals(0L, p64.padding)
        assertArrayEquals(PieceCidVerifier.zeroTreeHash(31), p64.expectedRoot)
    }

    // ------------------------------------------------------------------ Fail-closed invalid & unsupported CIDs

    @Test
    fun `frc-0069 invalid non-minimal height and height-1 CIDs are rejected as MalformedPieceCidException`() {
        // 508 bytes described at height 5 with 508 padding (minimal height is 4).
        assertThrows(MalformedPieceCidException::class.java) {
            PieceCidVerifier.parsePieceCidV2("bafkzcibd7qbqlxticxolgseegik2stpfgkkuwyf6kufex3doorkvmzpjuxwe4dz4")
        }
        // Tree height 1 (minimum allowed is 2).
        assertThrows(MalformedPieceCidException::class.java) {
            PieceCidVerifier.parsePieceCidV2("bafkzcibcaaa7ljp5iliwuibqe6mo63wtbglzwqyahursbwpq5dvjqmnje5m7wcy")
        }
    }

    @Test
    fun `malformed strings and bad multihash lengths throw MalformedPieceCidException`() {
        val malformed = listOf(
            "",
            "   ",
            "bafk-test-1",
            "bafkzcibfaketestpiece",
            "not-a-cid-at-all",
            "f01559120", // truncated hex CID
            // Overlong padding varint (0x80 0x00 instead of 0x00) at height 4 + 32 zero root bytes:
            "f0155912023800004" + "00".repeat(32),
        )
        for (bad in malformed) {
            assertThrows("Expected MalformedPieceCidException for '$bad'", MalformedPieceCidException::class.java) {
                PieceCidVerifier.parsePieceCidV2(bad)
            }
        }
    }

    @Test
    fun `valid non-v2 commitments throw UnsupportedPieceCommitmentException`() {
        // Valid PieceCIDv1 (CommPv1: codec 0xf101, multihash 0x1012, 32-byte digest).
        val commPv1 = "baga6ea4seaqes3nobte6ezpp4wqan2age2s5yxcatzotcvobhgcmv5wi2xh5mbi"
        assertThrows(UnsupportedPieceCommitmentException::class.java) {
            PieceCidVerifier.parsePieceCidV2(commPv1)
        }

        // Valid UnixFS raw SHA-256 CIDv1 (codec 0x55, multihash 0x12, 32-byte digest).
        val rawSha256CidV1 = "bafkreihdwdcefgh4dqkjv67uzcmw7ojee6xedzdetojuzjevtenxquvyku"
        assertThrows(UnsupportedPieceCommitmentException::class.java) {
            PieceCidVerifier.parsePieceCidV2(rawSha256CidV1)
        }

        // Valid CIDv0 (dag-pb SHA-256 base58btc).
        val cidV0 = "QmYwAPJzv5CZsnA625s3Xf2nemtYgPpHdWEz79ojWnPbdG"
        assertThrows(UnsupportedPieceCommitmentException::class.java) {
            PieceCidVerifier.parsePieceCidV2(cidV0)
        }
    }

    // ------------------------------------------------------------------ Streaming, subtrees & corruption

    @Test
    fun `streaming writes of prime chunk sizes and aligned subtree roots match whole-buffer hash`() {
        val size = 127 * 16 + 73 // crosses multiple quads, partial final quad, requires zero-tree folding
        val data = ByteArray(size) { i -> ((i * 31 + 17) and 0xFF).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(data)
        val parsed = PieceCidVerifier.parsePieceCidV2(cid)

        for (step in listOf(1, 7, 127, 128, 509, 4096)) {
            val hasher = PieceTreeHasher()
            var pos = 0
            while (pos < data.size) {
                val n = minOf(step, data.size - pos)
                hasher.update(data, pos, n)
                pos += n
            }
            assertEquals(data.size.toLong(), hasher.totalBytes)
            assertArrayEquals("step=$step", parsed.expectedRoot, hasher.finishRoot(parsed.treeHeight))
        }

        // Aligned subtree equivalence: two blocks of 127 * 8 = 1016 bytes (each height 5 = 32 leaves) -> height 6 root.
        val twoBlocks = ByteArray(2032) { i -> ((i * 13 + 5) and 0xFF).toByte() }
        val twoBlockCid = PieceCidVerifier.computePieceCidV2(twoBlocks)
        val twoBlockParsed = PieceCidVerifier.parsePieceCidV2(twoBlockCid)
        assertEquals(6, twoBlockParsed.treeHeight)

        val leftRoot = PieceCidVerifier.computeAlignedSubtreeRoot(twoBlocks, 0, 1016, subtreeHeight = 5)
        val rightRoot = PieceCidVerifier.computeAlignedSubtreeRoot(twoBlocks, 1016, 1016, subtreeHeight = 5)
        val combined = PieceCidVerifier.hashPair(leftRoot, rightRoot)
        assertArrayEquals(twoBlockParsed.expectedRoot, combined)
    }

    @Test
    fun `single-bit corruption anywhere and length mismatch throw PieceIntegrityMismatchException`() {
        val data = ByteArray(1500) { i -> (i and 0xFF).toByte() }
        val cid = PieceCidVerifier.computePieceCidV2(data)

        for (flipPos in listOf(0, 31, 126, 127, 750, data.lastIndex)) {
            val corrupted = data.copyOf()
            corrupted[flipPos] = (corrupted[flipPos].toInt() xor 0x01).toByte()
            assertThrows("flipPos=$flipPos", PieceIntegrityMismatchException::class.java) {
                PieceCidVerifier.verifyStream(cid, ByteArrayInputStream(corrupted))
            }
        }

        // Truncated stream
        assertThrows(PieceIntegrityMismatchException::class.java) {
            PieceCidVerifier.verifyStream(cid, ByteArrayInputStream(data.copyOf(data.size - 1)))
        }

        // Extra trailing byte
        assertThrows(PieceIntegrityMismatchException::class.java) {
            PieceCidVerifier.verifyStream(cid, ByteArrayInputStream(data + byteArrayOf(0)))
        }
    }

    // ------------------------------------------------------------------ Range header validation

    @Test
    fun `validatePieceRangeHeaders enforces 206, Content-Range offsets, total size, and rejects 200 fallback`() {
        val data = ByteArray(2048) { 0x2A }
        val cid = PieceCidVerifier.computePieceCidV2(data)

        // Valid 206 Partial Content for [512, 1023]
        val valid206 = rangeResponse(
            code = 206,
            contentType = "application/octet-stream",
            contentRange = "bytes 512-1023/2048",
            contentLength = "512",
        )
        assertNull(validatePieceRangeHeaders(valid206, cid, expectedStart = 512, expectedEndInclusive = 1023, expectedTotal = 2048))

        // 200 OK full-body fallback when start > 0 MUST be rejected
        val fallback200 = rangeResponse(
            code = 200,
            contentType = "application/octet-stream",
            contentRange = null,
            contentLength = "2048",
        )
        assertNotNull(validatePieceRangeHeaders(fallback200, cid, expectedStart = 512, expectedEndInclusive = 1023, expectedTotal = 2048))

        // Wrong start/end offsets in Content-Range
        val wrongOffsets = rangeResponse(
            code = 206,
            contentType = "application/octet-stream",
            contentRange = "bytes 0-511/2048",
            contentLength = "512",
        )
        assertNotNull(validatePieceRangeHeaders(wrongOffsets, cid, expectedStart = 512, expectedEndInclusive = 1023, expectedTotal = 2048))

        // Mismatched total length in Content-Range
        val wrongTotal = rangeResponse(
            code = 206,
            contentType = "application/octet-stream",
            contentRange = "bytes 512-1023/9999",
            contentLength = "512",
        )
        assertNotNull(validatePieceRangeHeaders(wrongTotal, cid, expectedStart = 512, expectedEndInclusive = 1023, expectedTotal = 2048))

        // HTML 206 error page rejected
        val html206 = rangeResponse(
            code = 206,
            contentType = "text/html",
            contentRange = "bytes 512-1023/2048",
            contentLength = "512",
        )
        assertNotNull(validatePieceRangeHeaders(html206, cid, expectedStart = 512, expectedEndInclusive = 1023, expectedTotal = 2048))
    }

    private fun rangeResponse(
        code: Int,
        contentType: String?,
        contentRange: String?,
        contentLength: String?,
    ): Response {
        val b = Response.Builder()
            .request(Request.Builder().url("https://sp.example.com/piece/test").build())
            .protocol(Protocol.HTTP_1_1)
            .code(code)
            .message(if (code == 206) "Partial Content" else "OK")
        if (contentType != null) b.header("Content-Type", contentType)
        if (contentRange != null) b.header("Content-Range", contentRange)
        if (contentLength != null) b.header("Content-Length", contentLength)
        return b.build()
    }
}
