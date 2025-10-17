package mvcc

import arrow.core.Either
import arrow.core.Option
import arrow.core.none
import arrow.core.raise.either
import arrow.core.some
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import java.nio.file.Path

class HashedHeapStorage<K, V>(
    private val baseDir: Path,
    private val serializer: (V) -> ByteArray,
    private val deserializer: (ByteArray) -> V,
    keySerializer: KSerializer<K>,
    logName: String = "index.log",
    snapshotName: String = "index.idx",
) : Storage<K, V> {
    private val json = Json { encodeDefaults = true }
    private val log = IndexLog<K>(baseDir.resolve(logName), keySerializer, json)
    private val snapshot = IndexSnapshot<K>(baseDir.resolve(snapshotName), keySerializer, json)

    private val index: MutableMap<K, Long> = mutableMapOf()
    private val heaps: MutableMap<K, HeapFile<V>> = mutableMapOf()
    private val mutex = Mutex()

    init {
        java.nio.file.Files
            .createDirectories(baseDir)
        snapshot.loadInto(index).onLeft { error("snapshot load failed: $it") }
        log.replayInto(index).onLeft { error("log replay failed: $it") }
    }

    private fun heapFor(key: K): HeapFile<V> =
        heaps.getOrPut(key) {
            val path = hashedPath(baseDir, key.toString(), ".heap")
            HeapFile(path, serializer, deserializer)
        }

    override suspend fun read(
        snapshotId: Long,
        key: K,
    ): Either<String, Option<V>> =
        either {
            mutex.withLock {
                val latestOffset = index[key] ?: return@withLock none<V>()
                var rec = heapFor(key).read(latestOffset)
                while (rec.txId > snapshotId && rec.prevOffset != 0L) {
                    rec = heapFor(key).read(rec.prevOffset)
                }
                if (rec.txId <= snapshotId) rec.value.some() else none()
            }
        }

    override suspend fun write(
        txId: Long,
        key: K,
        value: V,
    ): Either<String, Unit> =
        either {
            mutex.withLock {
                val heap = heapFor(key)
                val prevOffset = index[key] ?: 0L
                val newOffset = heap.append(txId, value, prevOffset)
                index[key] = newOffset
                log.appendAndSync(key, newOffset).bind()
            }
        }

    override suspend fun latestCommitted(key: K): Either<String, Option<Pair<Long, V>>> =
        either {
            mutex.withLock {
                index[key]?.let {
                    val rec = heapFor(key).read(it)
                    (rec.txId to rec.value).some()
                } ?: none()
            }
        }

    override suspend fun allKeys(): Either<String, Set<K>> = either { mutex.withLock { index.keys } }

    override suspend fun vacuum(minActiveTx: Long): Either<String, Unit> =
        either {
            mutex.withLock {
                val newOffsets = mutableMapOf<K, Long>()

                for ((key, latestOffset) in index) {
                    val heap = heapFor(key)
                    val latestRec = heap.read(latestOffset)

                    var rec = latestRec
                    val keep = mutableListOf<HeapRecord<V>>()

                    while (true) {
                        if (rec.txId >= minActiveTx || rec.prevOffset == 0L) {
                            keep.add(rec)
                        }
                        if (rec.prevOffset == 0L) break
                        rec = heap.read(rec.prevOffset)
                    }

                    // Always keep the latest record
                    if (keep.none { it.txId == latestRec.txId }) {
                        keep.add(latestRec)
                    }

                    // Rebuild compacted heap file
                    val tmp = hashedPath(baseDir, key.toString(), ".heap.compacted")
                    val newHeap = HeapFile(tmp, serializer, deserializer)
                    var prev = 0L
                    // Append records in ascending txId order so the last appended (latest) becomes the head
                    for (recToKeep in keep.sortedBy { it.txId }) {
                        prev = newHeap.append(recToKeep.txId, recToKeep.value, prev)
                    }
                    // 'prev' now points to the latest record's offset

                    // Replace old heap file
                    heap.close()
                    java.nio.file.Files.move(
                        tmp,
                        hashedPath(baseDir, key.toString(), ".heap"),
                        java.nio.file.StandardCopyOption.REPLACE_EXISTING,
                        java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                    )
                    heaps[key] = HeapFile(hashedPath(baseDir, key.toString(), ".heap"), serializer, deserializer)

                    newOffsets[key] = prev
                }

                // Update index + persist
                for ((k, off) in newOffsets) {
                    index[k] = off
                    log.appendAndSync(k, off).bind()
                }
                snapshot.rewriteAtomic(index).bind()
            }
        }
}
