package cloud.filecoin.foc.cache

import android.content.Context
import android.database.sqlite.SQLiteDatabase
import android.database.sqlite.SQLiteOpenHelper
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream
import java.io.InputStream
import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

/**
 * Disk-backed piece cache with LRU eviction, TTL freshness, and quota accounting.
 *
 * This is the Android/Kotlin analog of `logos-storage-nim/storage/stores/repostore/store.nim`.
 * Where the Nim version uses LevelDB, we use the filesystem for payloads and a
 * tiny SQLite table for metadata (size, mtime, last-access, expiry) — the same
 * information LevelDB records in the nim `RepoStore`.
 *
 * Layout on disk:
 *   {cacheDir}/pieces/{pieceCid}          — stored bytes (retrieved, or transformed)
 *   {cacheDir}/tmp/                       — in-flight downloads and transforms
 *   {cacheDir}/meta.db                    — sqlite metadata
 */
internal class LocalStore internal constructor(
    private val config: Config,
    private val meta: PieceMetaStore,
) {
    constructor(context: Context, config: Config) : this(
        config = config,
        meta = SqlitePieceMetaStore(context, File(config.cacheDir, "meta.db")),
    )

    private val piecesDir: File = File(config.cacheDir, "pieces").apply { mkdirs() }
    private val tmpDir: File = File(config.cacheDir, "tmp").apply {
        mkdirs()
        // Leftovers from a fetch or transform that was interrupted.
        listFiles()?.forEach { it.delete() }
    }
    private val lock = ReentrantLock()
    private val lastAccessClock = AtomicLong(0L)

    private fun nextAccessTimestamp(wallMs: Long = Instant.now().toEpochMilli()): Long =
        lastAccessClock.updateAndGet { prev -> if (wallMs > prev) wallMs else prev + 1L }

    /** The quota in force: [Config.quotaBytes], or sized once from free space via [Config.autoQuota]. */
    val quotaBytes: Long = config.autoQuota?.let { auto ->
        val free = runCatching { config.cacheDir.usableSpace }.getOrDefault(0L)
        if (free <= 0L) config.quotaBytes else auto.resolve(meta.totalBytes(), free)
    } ?: config.quotaBytes

    /** True iff bytes for [pieceCid] are on disk and not past their TTL. */
    fun hasBlock(pieceCid: String): Boolean {
        val row = meta.find(pieceCid) ?: return false
        if (isExpired(row.expiresAt)) return false
        return fileFor(pieceCid).isFile
    }

    /**
     * The stored file for [pieceCid], or null. Bumps last-access on hit. The path stays valid until
     * the piece is evicted or removed; a stream already open on it keeps reading after that, since
     * deleting an open file on Android only unlinks it.
     */
    fun file(pieceCid: String): File? {
        val row = meta.find(pieceCid) ?: return null
        if (isExpired(row.expiresAt)) return null
        val f = fileFor(pieceCid)
        if (!f.isFile) {
            // Metadata says we have it but the file vanished; clean up.
            lock.withLock { meta.delete(pieceCid) }
            return null
        }
        meta.touch(pieceCid, nextAccessTimestamp())
        return f
    }

    /** Returns bytes or null; does not touch the network. Bumps last-access on hit. */
    fun get(pieceCid: String): ByteArray? = file(pieceCid)?.readBytes()

    /** Streamed variant of [get]; caller is responsible for closing. */
    fun openStream(pieceCid: String): InputStream? = file(pieceCid)?.let(::FileInputStream)

    /** A fresh file in the cache's temp area, on the same filesystem as the pieces (so [install] can rename). */
    fun newTempFile(): File = File.createTempFile("piece-", ".tmp", tmpDir)

    /**
     * Atomically write [bytes] under [pieceCid], evicting older entries as needed
     * to stay under the quota. If eviction cannot free enough space, throws
     * [QuotaExceededException].
     */
    fun put(pieceCid: String, bytes: ByteArray) {
        val tmp = newTempFile()
        try {
            FileOutputStream(tmp).use { it.write(bytes) }
            install(pieceCid, tmp)
        } finally {
            tmp.delete()
        }
    }

    /**
     * Moves [source] (from [newTempFile]) into place under [pieceCid], evicting older entries as
     * needed. On [QuotaExceededException] nothing is evicted and [source] is left where it is.
     */
    fun install(pieceCid: String, source: File): File = lock.withLock {
        val now = Instant.now().toEpochMilli()
        val expiresAt = if (config.blockTtl.isZero) Long.MAX_VALUE
        else now + config.blockTtl.toMillis()

        val newSize = source.length()
        if (newSize > quotaBytes) {
            throw QuotaExceededException("Piece $pieceCid ($newSize bytes) exceeds quota $quotaBytes")
        }

        // Compute how much room we need after accounting for any existing copy.
        val existing = meta.find(pieceCid)?.sizeBytes ?: 0L
        val used = meta.totalBytes() - existing
        val budget = quotaBytes - used
        if (newSize > budget) evictUntil(newSize - budget, keep = pieceCid)

        val target = fileFor(pieceCid)
        if (!source.renameTo(target)) {
            throw RuntimeException("Failed to install piece $pieceCid into cache")
        }
        meta.upsert(pieceCid, newSize, nextAccessTimestamp(now), expiresAt)
        target
    }

    /** Remove one piece; no-op if absent. */
    fun remove(pieceCid: String): Boolean = lock.withLock {
        meta.find(pieceCid) ?: return@withLock false
        fileFor(pieceCid).delete()
        meta.delete(pieceCid)
        true
    }

    /** Summary suitable for the module's `space()` API. */
    fun space(): SpaceInfo = SpaceInfo(
        totalPieces = meta.count(),
        quotaMaxBytes = quotaBytes,
        quotaUsedBytes = meta.totalBytes(),
    )

    /** Wipe every cached piece; leaves the metadata schema intact. */
    fun clear(): Unit = lock.withLock {
        meta.forEachCid { pieceCid -> fileFor(pieceCid).delete() }
        meta.deleteAll()
    }

    // ----------------------------------------------------------------- internals

    private fun fileFor(pieceCid: String): File = File(piecesDir, pieceCid)

    private fun isExpired(expiresAt: Long): Boolean =
        expiresAt != Long.MAX_VALUE && Instant.now().toEpochMilli() > expiresAt

    /**
     * LRU eviction: drop least-recently-accessed pieces until we've freed [needed] bytes. Checks
     * first, so a piece that can't fit evicts nothing. [keep] is the piece being replaced.
     */
    private fun evictUntil(needed: Long, keep: String) {
        var available = 0L
        meta.forEachByLruAscending { row ->
            if (row.pieceCid != keep) available += row.sizeBytes
            available < needed
        }
        if (available < needed) {
            throw QuotaExceededException(
                "Cannot free $needed bytes under quota $quotaBytes; only $available evictable",
            )
        }
        var freed = 0L
        meta.forEachByLruAscending { row ->
            if (freed >= needed) return@forEachByLruAscending false
            if (row.pieceCid == keep) return@forEachByLruAscending true
            fileFor(row.pieceCid).delete()
            meta.delete(row.pieceCid)
            freed += row.sizeBytes
            true // keep going
        }
    }

    // ----------------------------------------------------------------- metadata

    internal data class MetaRow(
        val pieceCid: String,
        val sizeBytes: Long,
        val lastAccessMs: Long,
        val expiresAt: Long, // epoch ms, or Long.MAX_VALUE for "never"
    )
}

/**
 * Internal metadata abstraction so [LocalStore] / [NetworkStore] / [FocCache] orchestration
 * can be exercised on the host JVM without an Android SQLite runtime.
 */
internal interface PieceMetaStore {
    fun find(pieceCid: String): LocalStore.MetaRow?
    fun upsert(pieceCid: String, size: Long, lastAccess: Long, expiresAt: Long)
    fun touch(pieceCid: String, lastAccess: Long)
    fun delete(pieceCid: String)
    fun deleteAll()
    fun totalBytes(): Long
    fun count(): Long
    fun forEachByLruAscending(visit: (LocalStore.MetaRow) -> Boolean)
    fun forEachCid(visit: (String) -> Unit)
}

/** Production Android SQLite metadata store. */
internal class SqlitePieceMetaStore(context: Context, dbFile: File) : PieceMetaStore {
    private val helper = object : SQLiteOpenHelper(
        context.applicationContext, dbFile.absolutePath, null, 1,
    ) {
        override fun onCreate(db: SQLiteDatabase) {
            db.execSQL(
                """
                CREATE TABLE pieces (
                    piece_cid TEXT PRIMARY KEY,
                    size_bytes INTEGER NOT NULL,
                    last_access_ms INTEGER NOT NULL,
                    expires_at_ms INTEGER NOT NULL
                )
                """.trimIndent(),
            )
            db.execSQL("CREATE INDEX idx_last_access ON pieces(last_access_ms)")
        }

        override fun onUpgrade(db: SQLiteDatabase, oldV: Int, newV: Int) {
            // v1 only; migrations go here when we bump.
        }
    }

    override fun find(pieceCid: String): LocalStore.MetaRow? =
        helper.readableDatabase.rawQuery(
            "SELECT size_bytes, last_access_ms, expires_at_ms FROM pieces WHERE piece_cid = ?",
            arrayOf(pieceCid),
        ).use { c ->
            if (!c.moveToFirst()) null
            else LocalStore.MetaRow(pieceCid, c.getLong(0), c.getLong(1), c.getLong(2))
        }

    override fun upsert(pieceCid: String, size: Long, lastAccess: Long, expiresAt: Long) {
        helper.writableDatabase.execSQL(
            """
            INSERT INTO pieces(piece_cid, size_bytes, last_access_ms, expires_at_ms)
            VALUES(?,?,?,?)
            ON CONFLICT(piece_cid) DO UPDATE SET
                size_bytes = excluded.size_bytes,
                last_access_ms = excluded.last_access_ms,
                expires_at_ms = excluded.expires_at_ms
            """.trimIndent(),
            arrayOf<Any>(pieceCid as Any, size as Any, lastAccess as Any, expiresAt as Any),
        )
    }

    override fun touch(pieceCid: String, lastAccess: Long) {
        helper.writableDatabase.execSQL(
            "UPDATE pieces SET last_access_ms = ? WHERE piece_cid = ?",
            arrayOf<Any>(lastAccess as Any, pieceCid as Any),
        )
    }

    override fun delete(pieceCid: String) {
        helper.writableDatabase.execSQL(
            "DELETE FROM pieces WHERE piece_cid = ?", arrayOf(pieceCid),
        )
    }

    override fun deleteAll() {
        helper.writableDatabase.execSQL("DELETE FROM pieces")
    }

    override fun totalBytes(): Long =
        helper.readableDatabase.rawQuery("SELECT COALESCE(SUM(size_bytes),0) FROM pieces", null)
            .use { c -> if (c.moveToFirst()) c.getLong(0) else 0L }

    override fun count(): Long =
        helper.readableDatabase.rawQuery("SELECT COUNT(*) FROM pieces", null)
            .use { c -> if (c.moveToFirst()) c.getLong(0) else 0L }

    override fun forEachByLruAscending(visit: (LocalStore.MetaRow) -> Boolean) {
        helper.readableDatabase.rawQuery(
            "SELECT piece_cid, size_bytes, last_access_ms, expires_at_ms FROM pieces " +
                    "ORDER BY last_access_ms ASC",
            null,
        ).use { c ->
            while (c.moveToNext()) {
                val row = LocalStore.MetaRow(c.getString(0), c.getLong(1), c.getLong(2), c.getLong(3))
                if (!visit(row)) return
            }
        }
    }

    override fun forEachCid(visit: (String) -> Unit) {
        helper.readableDatabase.rawQuery("SELECT piece_cid FROM pieces", null).use { c ->
            while (c.moveToNext()) visit(c.getString(0))
        }
    }
}

/**
 * Thread-safe in-memory [PieceMetaStore] used only by JVM orchestration tests.
 * Exercises LRU/TTL/quota/install semantics without claiming Android SQLite driver coverage.
 */
internal class InMemoryPieceMetaStore : PieceMetaStore {
    private val rows = LinkedHashMap<String, LocalStore.MetaRow>()
    private val lock = ReentrantLock()
    private var accessSequence = 0L

    override fun find(pieceCid: String): LocalStore.MetaRow? = lock.withLock { rows[pieceCid] }

    override fun upsert(pieceCid: String, size: Long, lastAccess: Long, expiresAt: Long) = lock.withLock {
        accessSequence = maxOf(lastAccess, accessSequence + 1L)
        rows[pieceCid] = LocalStore.MetaRow(pieceCid, size, accessSequence, expiresAt)
    }

    override fun touch(pieceCid: String, lastAccess: Long) = lock.withLock {
        val existing = rows[pieceCid] ?: return@withLock
        accessSequence = maxOf(lastAccess, existing.lastAccessMs + 1L, accessSequence + 1L)
        rows[pieceCid] = existing.copy(lastAccessMs = accessSequence)
    }

    override fun delete(pieceCid: String) = lock.withLock {
        rows.remove(pieceCid)
        Unit
    }

    override fun deleteAll() = lock.withLock { rows.clear() }

    override fun totalBytes(): Long = lock.withLock { rows.values.sumOf { it.sizeBytes } }

    override fun count(): Long = lock.withLock { rows.size.toLong() }

    override fun forEachByLruAscending(visit: (LocalStore.MetaRow) -> Boolean) {
        val snapshot = lock.withLock { rows.values.sortedBy { it.lastAccessMs } }
        for (row in snapshot) {
            if (!visit(row)) return
        }
    }

    override fun forEachCid(visit: (String) -> Unit) {
        val snapshot = lock.withLock { rows.keys.toList() }
        for (cid in snapshot) visit(cid)
    }
}

/** Thrown when a new piece cannot fit under the quota even after eviction. */
class QuotaExceededException(msg: String) : RuntimeException(msg)
