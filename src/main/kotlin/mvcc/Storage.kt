package mvcc

import arrow.core.Either
import arrow.core.Option

interface Storage<K, V> {
    suspend fun read(snapshotId: Long, key: K): Either<String, Option<V>>
    suspend fun write(txId: Long, key: K, value: V): Either<String, Unit>
    suspend fun latestCommitted(key: K): Either<String, Option<Pair<Long, V>>>
    suspend fun allKeys(): Either<String, Set<K>>
    suspend fun vacuum(minActiveTx: Long): Either<String, Unit>
}

