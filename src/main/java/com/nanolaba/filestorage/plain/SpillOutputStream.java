package com.nanolaba.filestorage.plain;

import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Keeps a content whose length is not known yet: in memory up to a limit, in a temporary file beyond it. The writer may
 * close it, which does nothing.
 */
final class SpillOutputStream extends OutputStream {

    private final int limit;
    private final Path temp;
    private final ByteArrayOutputStream memory = new ByteArrayOutputStream();
    private OutputStream file;

    SpillOutputStream(int limit, Path temp) {
        this.limit = limit;
        this.temp = temp;
    }

    @Override
    public void write(int b) throws IOException {
        write(new byte[]{(byte) b}, 0, 1);
    }

    @Override
    public void write(byte[] b, int off, int len) throws IOException {
        if (file != null) {
            file.write(b, off, len);
        } else if (len > limit - memory.size()) {
            file = new BufferedOutputStream(Files.newOutputStream(temp));
            memory.writeTo(file);
            file.write(b, off, len);
        } else {
            memory.write(b, off, len);
        }
    }

    /**
     * What was written, once the writing is over.
     */
    InputStream content() throws IOException {
        if (file == null) {
            return new ByteArrayInputStream(memory.toByteArray());
        }
        file.close();
        return Files.newInputStream(temp);
    }

    /**
     * Deletes the temporary file, if there is one. First, since closing it writes what is buffered, which fails on a full
     * disk.
     */
    void delete() throws IOException {
        if (file != null) {
            try (OutputStream ignored = file) {
                Files.delete(temp);
            }
        }
    }
}
