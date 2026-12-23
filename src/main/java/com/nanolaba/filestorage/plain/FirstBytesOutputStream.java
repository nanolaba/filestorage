package com.nanolaba.filestorage.plain;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;

/**
 * Keeps the first bytes written to it and drops the rest: enough to see that a content is too long, however much is
 * written, and without an exception that the writer could swallow.
 */
final class FirstBytesOutputStream extends OutputStream {

    private final ByteArrayOutputStream kept = new ByteArrayOutputStream();
    private final int limit;

    FirstBytesOutputStream(int limit) {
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

    byte[] toByteArray() {
        return kept.toByteArray();
    }
}
