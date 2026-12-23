package com.nanolaba.filestorage.encrypted;

import java.io.IOException;
import java.io.OutputStream;

/**
 * Writes what is written to it to the target as an encrypted file, which {@link #finish()} ends.
 */
final class EncryptingOutputStream extends OutputStream {

    private final OutputStream target;
    private final ChunkCipher cipher;
    private final byte[] chunk = new byte[EncryptedFormat.CHUNK];
    private final byte[] stored = new byte[EncryptedFormat.STORED_CHUNK];
    private int length;

    EncryptingOutputStream(OutputStream target, ChunkCipher cipher, byte[] header) throws IOException {
        this.target = target;
        this.cipher = cipher;
        target.write(header);
    }

    @Override
    public void write(int b) throws IOException {
        write(new byte[]{(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        for (int written = 0; written < len; ) {
            if (length == chunk.length) {
                // Only now it is known not to be the last one.
                writeChunk(false);
            }
            int n = Math.min(len - written, chunk.length - length);
            System.arraycopy(b, off + written, chunk, length, n);
            length += n;
            written += n;
        }
    }

    /**
     * Flushes the target; the last chunk waits for more.
     */
    @Override
    public void flush() throws IOException {
        target.flush();
    }

    void finish() throws IOException {
        writeChunk(true);
    }

    private void writeChunk(boolean last) throws IOException {
        target.write(stored, 0, cipher.next(chunk, length, last, stored));
        length = 0;
    }
}
