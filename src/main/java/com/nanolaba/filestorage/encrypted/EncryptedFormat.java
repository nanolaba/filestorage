package com.nanolaba.filestorage.encrypted;

import java.util.Arrays;
import java.util.HexFormat;

/**
 * An encrypted file: a header of 48 bytes and the content in chunks of 64 KB, each encrypted with AES-256-GCM and
 * followed by its tag of 16 bytes.
 * <p>
 * The header is {@code NANOFSE}, the version of the format in a byte, the {@link EncryptionKey#id() id of the key} (8
 * bytes) and a random salt (32 bytes), from which and from the main key the {@link EncryptionKey#fileKey key of the
 * file} is derived. {@link ChunkCipher} describes a chunk. Only the last chunk is shorter than 64 KB; it is empty only
 * if the file is, so the size of the content follows from the size of the stored file.
 */
final class EncryptedFormat {

    static final int CHUNK = 64 * 1024;
    static final int TAG = 16;
    static final int STORED_CHUNK = CHUNK + TAG;

    private static final byte[] MAGIC = {'N', 'A', 'N', 'O', 'F', 'S', 'E'};
    static final byte VERSION = 1;
    private static final int KEY_ID = MAGIC.length + 1;
    private static final int SALT = KEY_ID + EncryptionKey.ID_LENGTH;
    static final int HEADER = SALT + EncryptionKey.LENGTH;

    private EncryptedFormat() {
    }

    static byte[] header(EncryptionKey key, byte[] salt) {
        byte[] header = Arrays.copyOf(MAGIC, HEADER);
        header[MAGIC.length] = VERSION;
        System.arraycopy(HexFormat.of().parseHex(key.id()), 0, header, KEY_ID, EncryptionKey.ID_LENGTH);
        System.arraycopy(salt, 0, header, SALT, salt.length);
        return header;
    }

    /**
     * Whether these first bytes of a file, 48 or all it has, begin an encrypted one.
     */
    static boolean isEncrypted(byte[] header) {
        return header.length > MAGIC.length && Arrays.equals(header, 0, MAGIC.length, MAGIC, 0, MAGIC.length);
    }

    static byte version(byte[] header) {
        return header[MAGIC.length];
    }

    static String keyId(byte[] header) {
        return HexFormat.of().formatHex(header, KEY_ID, SALT);
    }

    static byte[] salt(byte[] header) {
        return Arrays.copyOfRange(header, SALT, HEADER);
    }

    /**
     * The number of the last chunk of a content of this size, from 0.
     */
    static long lastChunk(long contentSize) {
        return Math.max(0, contentSize - 1) / CHUNK;
    }

    /**
     * The size of the content of a stored file of this size.
     *
     * @throws DamagedChunkException if no encrypted file has this size
     */
    static long contentSize(long storedSize) throws DamagedChunkException {
        long chunks = (storedSize - HEADER + STORED_CHUNK - 1) / STORED_CHUNK;
        long size = storedSize - HEADER - chunks * TAG;
        if (size < 0 || lastChunk(size) != chunks - 1) {
            throw new DamagedChunkException("No encrypted file is " + storedSize + " bytes long");
        }
        return size;
    }
}
