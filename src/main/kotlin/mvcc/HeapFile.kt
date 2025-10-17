package mvcc

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.channels.FileChannel
import java.nio.file.Path
import java.nio.file.StandardOpenOption.CREATE
import java.nio.file.StandardOpenOption.READ
import java.nio.file.StandardOpenOption.WRITE

/**
 * Heap file layout per record (little-endian):
 * [txId:8][prevOffset:8][valueLength:4][valueBytes]
 */
private const val TX_ID_BYTES = java.lang.Long.BYTES // 8 bytes for a Long
private const val PREV_OFFSET_BYTES = java.lang.Long.BYTES // 8 bytes for a Long
private const val VALUE_LENGTH_BYTES = Integer.BYTES // 4 bytes for an Int
private const val HEADER_BYTES = TX_ID_BYTES + PREV_OFFSET_BYTES + VALUE_LENGTH_BYTES // 20 bytes

data class HeapRecord<V>(
    val txId: Long,
    val prevOffset: Long,
    val value: V,
    val offset: Long,
)

class HeapFile<V>(
    val path: Path,
    val serializer: (V) -> ByteArray,
    val deserializer: (ByteArray) -> V,
) {
    private val ch = FileChannel.open(path, CREATE, READ, WRITE)

    fun append(
        txId: Long,
        value: V,
        prevOffset: Long,
    ): Long {
        val bytes = serializer(value)
        val buf = ByteBuffer.allocate(HEADER_BYTES + bytes.size).order(ByteOrder.LITTLE_ENDIAN)
        buf.putLong(txId)
        buf.putLong(prevOffset)
        buf.putInt(bytes.size)
        buf.put(bytes)
        buf.flip()
        val offset = ch.size()
        ch.position(offset).write(buf)
        ch.force(true)
        return offset
    }

    fun read(offset: Long): HeapRecord<V> {
        ch.position(offset)
        val header = ByteBuffer.allocate(HEADER_BYTES).order(ByteOrder.LITTLE_ENDIAN)
        ch.read(header)
        header.flip()
        val txId = header.long
        val prevOffset = header.long
        val len = header.int
        val data = ByteBuffer.allocate(len)
        ch.read(data)
        return HeapRecord(txId, prevOffset, deserializer(data.array()), offset)
    }

    fun close() = ch.close()
}
