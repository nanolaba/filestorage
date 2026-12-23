package com.nanolaba.filestorage.encrypted;

import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;

/**
 * Gives the chunks of a source as a {@link ChunkCipher} encrypts or decrypts them. A failure of the source or a
 * damaged chunk is thrown to the reader, again at every further read, so it never looks like the end of the file.
 * <p>
 * Closing this stream closes the source.
 */
final class ChunkInputStream extends InputStream {

    private final InputStream source;
    private final ChunkCipher cipher;
    private final byte[] input;
    private int inputLength;
    private final byte[] output = new byte[EncryptedFormat.STORED_CHUNK];
    private int position;
    private int limit;
    private boolean last;
    private boolean closed;
    private long bytesRead;

    /**
     * @param before what the stream gives before the chunks: the header of a file, or nothing
     */
    ChunkInputStream(InputStream source, ChunkCipher cipher, byte... before) {
        this.source = source;
        this.cipher = cipher;
        // One byte more than a chunk: it tells whether the chunk is the last one.
        this.input = new byte[cipher.inputChunk() + 1];
        System.arraycopy(before, 0, output, 0, before.length);
        this.limit = before.length;
    }

    /**
     * How many bytes have been read from the source.
     */
    long getBytesRead() {
        return bytesRead;
    }

    /**
     * Prepares the next chunk if the current one is given.
     *
     * @return {@code false} at the end of the file
     */
    boolean advance() throws IOException {
        if (closed) {
            throw new IOException("Stream closed");
        }
        while (position == limit) {
            if (last) {
                return false;
            }
            nextChunk();
        }
        return true;
    }

    private void nextChunk() throws IOException {
        for (int n; inputLength < input.length
                && (n = source.read(input, inputLength, input.length - inputLength)) >= 0; ) {
            inputLength += n;
            bytesRead += n;
        }
        boolean isLast = inputLength < input.length;
        int length = isLast ? inputLength : input.length - 1;
        limit = cipher.next(input, length, isLast, output);
        position = 0;
        last = isLast;
        // The byte after the chunk begins the next one.
        input[0] = input[input.length - 1];
        inputLength = 1;
    }

    @Override
    public int read() throws IOException {
        return advance() ? output[position++] & 0xFF : -1;
    }

    /**
     * Fills the buffer unless the file ends: a storage writes to the disk what one read gives.
     */
    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        Objects.checkFromIndexSize(off, len, b.length);
        int given = 0;
        while (given < len && advance()) {
            int n = Math.min(len - given, limit - position);
            System.arraycopy(output, position, b, off + given, n);
            position += n;
            given += n;
        }
        return given == 0 && len > 0 ? -1 : given;
    }

    /**
     * 0 only at the end of the file: a {@link java.util.zip.GZIPInputStream} takes 0 for the end of a .gz.
     */
    @Override
    public int available() throws IOException {
        return advance() ? limit - position : 0;
    }

    @Override
    public void close() throws IOException {
        closed = true;
        source.close();
    }
}
