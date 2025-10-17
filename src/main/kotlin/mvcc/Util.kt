package mvcc

import java.nio.file.Path
import java.security.MessageDigest

// Each directory level uses this many hex characters from the key's SHA-256 hash
private const val HASH_DIR_SEGMENT_CHARS = 2

fun hashedPath(
    baseDir: Path,
    key: String,
    extension: String,
): Path {
    val hash = MessageDigest.getInstance("SHA-256").digest(key.toByteArray())
    val hex = hash.joinToString("") { "%02x".format(it) }

    // Derive the first three directory segments from the hash
    val s1 = 0
    val s2 = s1 + HASH_DIR_SEGMENT_CHARS
    val s3 = s2 + HASH_DIR_SEGMENT_CHARS
    val s4 = s3 + HASH_DIR_SEGMENT_CHARS

    val d1 = hex.substring(s1, s2)
    val d2 = hex.substring(s2, s3)
    val d3 = hex.substring(s3, s4)

    val dir = baseDir.resolve(d1).resolve(d2).resolve(d3)
    java.nio.file.Files
        .createDirectories(dir)
    return dir.resolve("$hex$extension")
}
