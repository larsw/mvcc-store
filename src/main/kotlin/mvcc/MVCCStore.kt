package mvcc

import arrow.core.Either
import arrow.core.Option
import arrow.core.raise.either
import arrow.core.raise.ensure
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

private const val FIRST_TX_ID: Long = 1L
private const val NO_COMMIT_ID: Long = 0L

class MVCCStore<K, V>(
    private val storage: Storage<K, V>,
) {
    private var nextTxId: Long = FIRST_TX_ID
    private val activeTx: MutableSet<Long> = mutableSetOf()
    private var latestCommitted: Long = NO_COMMIT_ID
    private val mutex = Mutex()

    suspend fun beginTransaction(): Either<String, Transaction<K, V>> =
        either {
            mutex.withLock {
                val txId = nextTxId++
                val snapshotId = latestCommitted
                activeTx.add(txId)
                Transaction(txId, snapshotId, this@MVCCStore)
            }
        }

    suspend fun beginReadTransaction(): Either<String, ReadTransaction<K, V>> =
        either {
            mutex.withLock {
                val snapshotId = latestCommitted
                ReadTransaction(snapshotId, this@MVCCStore)
            }
        }

    internal suspend fun read(
        snapshotId: Long,
        key: K,
    ): Either<String, Option<V>> = storage.read(snapshotId, key)

    internal suspend fun commit(tx: Transaction<K, V>): Either<String, Unit> =
        either {
            mutex.withLock {
                for ((k, _) in tx.writes) {
                    val latest = storage.latestCommitted(k).bind()
                    ensure(latest.fold({ true }, { it.first <= tx.snapshotId })) {
                        "Write conflict on key '$k'"
                    }
                }
                tx.writes.forEach { (k, v) -> storage.write(tx.txId, k, v).bind() }
                latestCommitted = maxOf(latestCommitted, tx.txId)
                activeTx.remove(tx.txId)
            }
        }

    internal suspend fun rollback(tx: Transaction<K, V>): Either<String, Unit> =
        either {
            mutex.withLock { activeTx.remove(tx.txId) }
        }

    suspend fun vacuum(): Either<String, Unit> =
        either {
            mutex.withLock {
                val minActive = activeTx.minOrNull() ?: Long.MAX_VALUE
                storage.vacuum(minActive).bind()
            }
        }

    suspend fun <A> withTransaction(block: suspend Transaction<K, V>.() -> A): Either<String, A> =
        either {
            val tx = beginTransaction().bind()
            val result =
                runCatching { block(tx) }.getOrElse {
                    rollback(tx).bind()
                    raise("Transaction failed: ${it.message}")
                }
            commit(tx).bind()
            result
        }

    suspend fun <A> withReadTransaction(block: suspend ReadTransaction<K, V>.() -> A): Either<String, A> =
        either {
            val tx = beginReadTransaction().bind()
            block(tx)
        }
}
