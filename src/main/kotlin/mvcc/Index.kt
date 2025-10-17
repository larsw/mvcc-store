package mvcc

import arrow.core.Either
import arrow.core.raise.either
import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import java.nio.channels.FileChannel
import java.nio.file.Path
import java.nio.file.StandardOpenOption.APPEND
import java.nio.file.StandardOpenOption.CREATE
import java.nio.file.StandardOpenOption.TRUNCATE_EXISTING
import java.nio.file.StandardOpenOption.WRITE
import java.util.zip.CRC32

@Serializable
data class IndexEntry<K>(
    val key: K,
    val offset: Long,
)

@Serializable
data class IndexRecord(
    val entryJson: String,
    val crc32: Long,
)

private fun crc32(data: String): Long = CRC32().apply { update(data.toByteArray()) }.value

class IndexLog<K>(
    private val logPath: Path,
    private val keySerializer: KSerializer<K>,
    private val json: Json = Json { encodeDefaults = true },
) {
    fun appendAndSync(
        key: K,
        offset: Long,
    ): Either<String, Unit> =
        either {
            val entryJson = json.encodeToString(IndexEntry.serializer(keySerializer), IndexEntry(key, offset))
            val rec = IndexRecord(entryJson, crc32(entryJson))
            val line = json.encodeToString(IndexRecord.serializer(), rec) + "\n"
            runCatching {
                FileChannel.open(logPath, CREATE, WRITE, APPEND).use { ch ->
                    val buf = java.nio.ByteBuffer.wrap(line.toByteArray())
                    while (buf.hasRemaining()) ch.write(buf)
                    ch.force(true)
                }
            }.onFailure { raise("index log append: ${it.message}") }
        }

    fun replayInto(target: MutableMap<K, Long>): Either<String, Unit> =
        either {
            if (!java.nio.file.Files
                    .exists(logPath)
            ) {
                return@either Unit
            }
            val lines =
                runCatching {
                    java.nio.file.Files
                        .readAllLines(logPath)
                }.getOrElse { raise("index log read: ${it.message}") }
            var validBytes = 0L
            for (line in lines) {
                if (line.isBlank()) {
                    validBytes += line.toByteArray().size
                    continue
                }
                val record = runCatching { json.decodeFromString(IndexRecord.serializer(), line) }.getOrElse { break }
                if (crc32(record.entryJson) != record.crc32) break
                val entry =
                    runCatching { json.decodeFromString(IndexEntry.serializer(keySerializer), record.entryJson) }
                        .getOrElse { break }
                target[entry.key] = entry.offset
                validBytes += line.toByteArray().size
            }
            runCatching {
                FileChannel.open(logPath, WRITE).use { ch ->
                    if (validBytes < ch.size()) {
                        ch.truncate(validBytes)
                        ch.force(true)
                    }
                }
            }.onFailure { raise("index log truncate: ${it.message}") }
        }
}

class IndexSnapshot<K>(
    private val idxPath: Path,
    private val keySerializer: KSerializer<K>,
    private val json: Json = Json { encodeDefaults = true },
) {
    fun loadInto(target: MutableMap<K, Long>): Either<String, Unit> =
        either {
            if (!java.nio.file.Files
                    .exists(idxPath)
            ) {
                return@either Unit
            }
            runCatching {
                java.nio.file.Files.newBufferedReader(idxPath).use { r ->
                    r.lineSequence().forEach { line ->
                        if (line.isBlank()) return@forEach
                        val entry = json.decodeFromString(IndexEntry.serializer(keySerializer), line)
                        target[entry.key] = entry.offset
                    }
                }
            }.onFailure { raise("index snapshot load: ${it.message}") }
        }

    fun rewriteAtomic(map: Map<K, Long>): Either<String, Unit> =
        either {
            val tmp = idxPath.resolveSibling(idxPath.fileName.toString() + ".tmp")
            val lines =
                buildString {
                    map.forEach { (k, off) ->
                        append(json.encodeToString(IndexEntry.serializer(keySerializer), IndexEntry(k, off)))
                        append('\n')
                    }
                }
            runCatching {
                FileChannel.open(tmp, CREATE, WRITE, TRUNCATE_EXISTING).use { ch ->
                    val buf = java.nio.ByteBuffer.wrap(lines.toByteArray())
                    while (buf.hasRemaining()) ch.write(buf)
                    ch.force(true)
                }
                java.nio.file.Files.move(
                    tmp,
                    idxPath,
                    java.nio.file.StandardCopyOption.REPLACE_EXISTING,
                    java.nio.file.StandardCopyOption.ATOMIC_MOVE,
                )
            }.onFailure {
                runCatching {
                    java.nio.file.Files
                        .deleteIfExists(tmp)
                }
                raise("index snapshot rewrite: ${it.message}")
            }
        }
}
