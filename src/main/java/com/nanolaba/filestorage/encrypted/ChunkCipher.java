package com.nanolaba.filestorage.encrypted;

import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import java.nio.ByteBuffer;
import java.security.GeneralSecurityException;

/**
 * Encrypts or decrypts the chunks of one file, one after another.
 * <p>
 * The nonce of a chunk is three zero bytes, its number from 0 in eight bytes, big-endian, and a byte that is 1 for the
 * last chunk and 0 for the others: so chunks that change places and a file that is cut off are found. A nonce is never
 * used twice, since every file has a key of its own. The additional authenticated data of every chunk are the header of
 * the file and its id in eight bytes, big-endian: so neither the header can be changed nor the file pass for another.
 */
final class ChunkCipher {

    private static final int NONCE = 12;

    private final Cipher cipher;
    private final int mode;
    private final SecretKey key;
    private final byte[] header;
    private final long id;
    private long number;

    /**
     * @param mode       {@link Cipher#ENCRYPT_MODE} or {@link Cipher#DECRYPT_MODE}
     * @param firstChunk the number of the chunk to begin with
     */
    ChunkCipher(int mode, SecretKey key, byte[] header, long id, long firstChunk) {
        try {
            this.cipher = Cipher.getInstance("AES/GCM/NoPadding");
        } catch (GeneralSecurityException e) {
            // Every Java platform has it.
            throw new IllegalStateException(e);
        }
        this.mode = mode;
        this.key = key;
        this.header = header;
        this.id = id;
        this.number = firstChunk;
    }

    /**
     * How many bytes every chunk but the last has.
     */
    int inputChunk() {
        return mode == Cipher.ENCRYPT_MODE ? EncryptedFormat.CHUNK : EncryptedFormat.STORED_CHUNK;
    }

    /**
     * Encrypts or decrypts the next chunk; one that failed is still the next.
     *
     * @param last whether the file ends with it
     * @param out  where the result goes, from the beginning: it holds a stored chunk
     * @return the length of the result
     * @throws DamagedChunkException if it is not the chunk that was encrypted at this place of this file
     */
    int next(byte[] in, int length, boolean last, byte[] out) throws DamagedChunkException {
        if (mode == Cipher.DECRYPT_MODE && length < EncryptedFormat.TAG) {
            throw damaged(null); // the JDK has another exception for it in every version
        }
        byte[] nonce = ByteBuffer.allocate(NONCE).putLong(NONCE - 9, number)
                .put(NONCE - 1, (byte) (last ? 1 : 0)).array();
        try {
            cipher.init(mode, key, new GCMParameterSpec(EncryptedFormat.TAG * 8, nonce));
            cipher.updateAAD(header);
            cipher.updateAAD(ByteBuffer.allocate(8).putLong(0, id));
            int n = cipher.doFinal(in, 0, length, out, 0);
            number++;
            return n;
        } catch (AEADBadTagException e) {
            throw damaged(e);
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException(e);
        }
    }

    private DamagedChunkException damaged(Throwable cause) {
        return new DamagedChunkException("Chunk " + number + " of the file for id '" + id + "' is not the one that was "
                + "saved: the file was changed, cut off or stored under another id", cause);
    }
}
