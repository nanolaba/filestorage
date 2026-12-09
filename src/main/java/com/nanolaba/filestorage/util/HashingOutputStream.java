package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.SaveResult;

import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.security.MessageDigest;

/**
 * Counts and hashes what is written through it, for the {@link SaveResult} of a write. Closing it flushes the target
 * and leaves it open: the storage that hands it to a writer closes the target itself, and many wrappers, such as a
 * ZipOutputStream, close the stream under them.
 * <p>
 * Used by the storages of this library; not part of its API, and may change in any release.
 */
public final class HashingOutputStream extends FilterOutputStream {

    private final MessageDigest digest = Sha256.newDigest();
    private long count;
    private boolean closed;

    /**
     * Passes what is written to the target.
     *
     * @param out the target, which {@link #close()} leaves open
     */
    public HashingOutputStream(OutputStream out) {
        super(out);
    }

    @Override
    public void write(int b) throws IOException {
        ensureOpen();
        out.write(b);
        digest.update((byte) b);
        count++;
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        ensureOpen();
        out.write(b, off, len);
        digest.update(b, off, len);
        count += len;
    }

    @Override
    public void flush() throws IOException {
        if (!closed) {
            out.flush();
        }
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            out.flush();
        }
    }

    private void ensureOpen() throws IOException {
        if (closed) {
            throw new IOException("Stream closed");
        }
    }

    /**
     * What was written; call it once, when the writing is over.
     *
     * @return the number of bytes written and their SHA-256
     */
    public SaveResult result() {
        return new SaveResult(count, Sha256.hex(digest));
    }
}
