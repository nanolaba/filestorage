package com.nanolaba.filestorage;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

public final class TestStreams {

    public static final int KB = 1024;
    public static final int MB = 1024 * KB;

    private TestStreams() {
    }

    public static InputStream bytes(String s) {
        return new ByteArrayInputStream(s.getBytes(StandardCharsets.UTF_8));
    }

    public static String text(InputStream in) throws IOException {
        try (in) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    /** Text that compresses about as well as a typical document. */
    public static byte[] compressibleText(int size, long seed) {
        String[] words = {"заключение", "эксперт", "the", "storage", "file", "суд", "of", "and", "2026", "\n"};
        Random random = new Random(seed);
        StringBuilder sb = new StringBuilder(size);
        while (sb.length() < size) {
            sb.append(words[random.nextInt(words.length)]).append(' ');
        }
        return Arrays.copyOf(sb.toString().getBytes(StandardCharsets.UTF_8), size);
    }

    /**
     * Random bytes, as a JPEG or a ZIP begins, followed by text: compressing it whole shrinks it, storing it whole
     * does not, which shows which way a compressor went.
     */
    public static byte[] startsIncompressible(int randomSize, int textSize) throws IOException {
        java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
        out.write(new PseudoRandomInputStream(randomSize, 11).readAllBytes());
        out.write(compressibleText(textSize, 12));
        return out.toByteArray();
    }

    /**
     * Compares two streams chunk by chunk, so files larger than memory can be checked.
     */
    public static void assertSameContent(InputStream expected, InputStream actual) throws IOException {
        long position = 0;
        while (true) {
            byte[] e = expected.readNBytes(MB);
            byte[] a = actual.readNBytes(MB);
            if (!Arrays.equals(e, a)) {
                assertEquals(e.length, a.length, "length of the chunk at " + position);
                assertArrayEquals(e, a, "content of the chunk at " + position);
            }
            if (e.length == 0) {
                return;
            }
            position += e.length;
        }
    }

    /**
     * Incompressible bytes generated on the fly: a stream of any length without holding it in memory or on disk.
     * The same seed gives the same bytes.
     */
    public static final class PseudoRandomInputStream extends InputStream {

        private final long size;
        private long position;
        private long state;
        private long word;

        public PseudoRandomInputStream(long size, long seed) {
            this.size = size;
            this.state = seed == 0 ? 1 : seed;
        }

        @Override
        public int read() {
            if (position >= size) {
                return -1;
            }
            return nextByte();
        }

        @Override
        public int read(byte[] b, int off, int len) {
            if (len == 0) {
                return 0;
            }
            if (position >= size) {
                return -1;
            }
            int n = (int) Math.min(len, size - position);
            for (int i = 0; i < n; i++) {
                b[off + i] = (byte) nextByte();
            }
            return n;
        }

        private int nextByte() {
            int shift = (int) (position++ & 7);
            if (shift == 0) {
                state ^= state << 13;
                state ^= state >>> 7;
                state ^= state << 17;
                word = state;
            }
            return (int) (word >>> (shift * 8)) & 0xFF;
        }
    }

    /**
     * Gives some bytes and then breaks, as an upload does when the client goes away.
     */
    public static final class BrokenInputStream extends InputStream {

        private int left;
        private boolean closed;

        public BrokenInputStream(int bytesBeforeFailure) {
            this.left = bytesBeforeFailure;
        }

        @Override
        public int read() throws IOException {
            if (left-- <= 0) {
                throw new IOException("connection reset");
            }
            return 'a';
        }

        @Override
        public void close() {
            closed = true;
        }

        public boolean isClosed() {
            return closed;
        }
    }
}
