package mvcc

import arrow.core.None
import arrow.core.Some
import arrow.core.getOrElse
import arrow.core.right
import io.kotest.core.spec.style.StringSpec
import io.kotest.matchers.shouldBe
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.builtins.serializer
import java.nio.ByteBuffer
import java.nio.file.Files

class MVCCStoreTest :
    StringSpec({

        "basic write and read" {
            val dir = Files.createTempDirectory("mvcc-test")
            val storage =
                HashedHeapStorage(
                    dir,
                    serializer = { v: Int -> ByteBuffer.allocate(4).putInt(v).array() },
                    deserializer = { b -> ByteBuffer.wrap(b).int },
                    keySerializer = String.serializer(),
                )
            val db = MVCCStore(storage)

            runBlocking {
                db.withTransaction {
                    write("foo", 123)
                }
                val value = db.withReadTransaction { read("foo") }.getOrElse { None }
                value shouldBe Some(123).right()
            }
        }
    })
