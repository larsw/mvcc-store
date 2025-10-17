package mvcc

import arrow.core.Either
import arrow.core.Option

class Transaction<K, V>(
    val txId: Long,
    val snapshotId: Long,
    private val store: MVCCStore<K, V>,
) {
    internal val writes = mutableMapOf<K, V>()

    suspend fun read(key: K): Either<String, Option<V>> = store.read(snapshotId, key)

    fun write(
        key: K,
        value: V,
    ) {
        writes[key] = value
    }

    suspend fun commit(): Either<String, Unit> = store.commit(this)

    suspend fun rollback(): Either<String, Unit> = store.rollback(this)
}

class ReadTransaction<K, V>(
    val snapshotId: Long,
    private val store: MVCCStore<K, V>,
) {
    suspend fun read(key: K): Either<String, Option<V>> = store.read(snapshotId, key)
}
