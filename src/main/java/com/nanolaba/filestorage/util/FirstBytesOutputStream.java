package com.nanolaba.filestorage.util;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;

/**
 * Keeps the first bytes written to it and drops the rest: enough to see that a content is too long, however much is
 * written, and without an exception that the writer could swallow.
 * <p>
 * Used by the storages of this library; not part of its API, and may change in any release.
 */
public final class FirstBytesOutputStream extends OutputStream {

    private final ByteArrayOutputStream kept = new ByteArrayOutputStream();
    private final int limit;

    /**
     * Keeps up to {@code limit} bytes.
     *
     * @param limit how many of the first bytes to keep
     */
    public FirstBytesOutputStream(int limit) {
        this.limit = limit;
    }

    @Override
    public void write(int b) {
        if (kept.size() < limit) {
            kept.write(b);
        }
    }

    @Override
    public void write(byte[] b, int off, int len) {
        kept.write(b, off, Math.min(len, limit - kept.size()));
    }

    /**
     * What was kept.
     *
     * @return the first bytes written: as many as the limit, or fewer if fewer were written
     */
    public byte[] toByteArray() {
        return kept.toByteArray();
    }
}
