package mvcc

import arrow.core.getOrElse
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.builtins.serializer
import java.nio.ByteBuffer
import java.nio.file.Files

class ConcurrencyTest :
    StringSpec({

        "conflicting writes are detected" {
            val dir = Files.createTempDirectory("mvcc-concurrency")
            val storage =
                HashedHeapStorage(
                    dir,
                    serializer = { v: Int -> ByteBuffer.allocate(4).putInt(v).array() },
                    deserializer = { b -> ByteBuffer.wrap(b).int },
                    keySerializer = String.serializer(),
                )
            val db = MVCCStore(storage)

            runBlocking {
                val tx1 = db.beginTransaction().getOrElse { error("begin tx1: $it") }
                val tx2 = db.beginTransaction().getOrElse { error("begin tx2: $it") }

                tx1.write("foo", 1)
                tx2.write("foo", 2)

                val res2 = tx2.commit()
                res2.isRight() shouldBe true

                val res1 = tx1.commit()
                res1.isLeft() shouldBe true
            }
        }
    })
