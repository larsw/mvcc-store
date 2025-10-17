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

class VacuumTest :
    StringSpec({

        "vacuum removes old versions" {
            val dir = Files.createTempDirectory("mvcc-vacuum")
            val storage =
                HashedHeapStorage(
                    dir,
                    serializer = { v: Int -> ByteBuffer.allocate(4).putInt(v).array() },
                    deserializer = { b -> ByteBuffer.wrap(b).int },
                    keySerializer = String.serializer(),
                )
            val db = MVCCStore(storage)

            runBlocking {
                db.withTransaction { write("foo", 1) }
                db.withTransaction { write("foo", 2) }
                db.withTransaction { write("foo", 3) }

                val before = db.withReadTransaction { read("foo") }.getOrElse { None }
                before shouldBe Some(3).right()

                db.vacuum()

                val after = db.withReadTransaction { read("foo") }.getOrElse { None }
                after shouldBe Some(3).right()
            }
        }
    })
