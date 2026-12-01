package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.TestStreams.BrokenInputStream;
import com.nanolaba.filestorage.TestStreams.PseudoRandomInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.zip.Deflater;
import java.util.zip.GZIPInputStream;

import static com.nanolaba.filestorage.TestStreams.KB;
import static com.nanolaba.filestorage.TestStreams.MB;
import static com.nanolaba.filestorage.TestStreams.compressibleText;
import static com.nanolaba.filestorage.TestStreams.startsIncompressible;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class GzipCompressingInputStreamTest {

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 100, 64 * KB, 64 * KB + 1, 3 * MB})
    void outputIsAGzipOfTheInput(int size) throws Exception {
        byte[] input = compressibleText(size, size);

        byte[] gzip = readAll(compressing(input, Deflater.DEFAULT_COMPRESSION), 64 * KB);

        assertArrayEquals(input, gunzip(gzip));
    }

    @Test
    void incompressibleInputSurvives() throws Exception {
        byte[] input = new PseudoRandomInputStream(3 * MB, 7).readAllBytes();

        assertArrayEquals(input, gunzip(readAll(compressing(input, Deflater.BEST_COMPRESSION), 64 * KB)));
    }

    @Test
    void readingByOneByteGivesTheSameGzip() throws Exception {
        byte[] input = compressibleText(200 * KB, 1);
        ByteArrayOutputStream gzip = new ByteArrayOutputStream();

        try (InputStream in = compressing(input, Deflater.DEFAULT_COMPRESSION)) {
            for (int b; (b = in.read()) != -1; ) {
                gzip.write(b);
            }
        }

        assertArrayEquals(input, gunzip(gzip.toByteArray()));
    }

    @Test
    void readingInSmallChunksGivesTheSameGzip() throws Exception {
        byte[] input = compressibleText(200 * KB, 2);

        assertArrayEquals(input, gunzip(readAll(compressing(input, Deflater.DEFAULT_COMPRESSION), 7)));
    }

    @Test
    void countsTheBytesReadFromTheSource() throws Exception {
        byte[] input = compressibleText(100 * KB, 3);
        GzipCompressingInputStream in = compressing(input, Deflater.DEFAULT_COMPRESSION);

        readAll(in, 64 * KB);

        assertEquals(input.length, in.getBytesRead());
    }

    @Test
    void compressionLevelIsApplied() throws Exception {
        byte[] input = compressibleText(MB, 4);

        int stored = readAll(compressing(input, Deflater.NO_COMPRESSION), 64 * KB).length;
        int fast = readAll(compressing(input, Deflater.BEST_SPEED), 64 * KB).length;
        int best = readAll(compressing(input, Deflater.BEST_COMPRESSION), 64 * KB).length;

        assertTrue(stored > input.length, "stored: " + stored);
        assertTrue(best < fast, "best " + best + ", fast " + fast);
    }

    /**
     * Deflating a JPEG or a ZIP costs CPU for nothing: when the first buffer doesn't compress, the rest is stored.
     * Text after a random start shows which way it went.
     */
    @Test
    void anInputThatStartsIncompressibleIsStored() throws Exception {
        byte[] input = startsIncompressible(8 * KB, MB);

        byte[] gzip = readAll(skipping(input), 64 * KB);

        assertTrue(gzip.length > input.length, "compressed to " + gzip.length);
        assertArrayEquals(input, gunzip(gzip));
    }

    @Test
    void anInputThatStartsCompressibleIsCompressed() throws Exception {
        byte[] input = compressibleText(MB, 5);

        byte[] gzip = readAll(skipping(input), 64 * KB);

        assertTrue(gzip.length < input.length / 2, "compressed to " + gzip.length);
        assertArrayEquals(input, gunzip(gzip));
    }

    @Test
    void withoutSkippingEverythingIsCompressed() throws Exception {
        byte[] input = startsIncompressible(8 * KB, MB);

        byte[] gzip = readAll(compressing(input, Deflater.DEFAULT_COMPRESSION), 64 * KB);

        assertTrue(gzip.length < input.length / 2, "compressed to " + gzip.length);
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 100, 8 * KB - 1, 8 * KB, 8 * KB + 1})
    void shortInputsSurviveSkipping(int size) throws Exception {
        byte[] input = new PseudoRandomInputStream(size, size).readAllBytes();

        assertArrayEquals(input, gunzip(readAll(skipping(input), 64 * KB)));
    }

    /**
     * A source that gives a few bytes at a time, as a network stream does: the first buffer is still filled.
     */
    @Test
    void theFirstBufferOfASlowSourceIsSampledWhole() throws Exception {
        byte[] input = startsIncompressible(8 * KB, MB);
        InputStream trickle = new ByteArrayInputStream(input) {
            @Override
            public synchronized int read(byte[] b, int off, int len) {
                return super.read(b, off, Math.min(len, 100));
            }
        };

        byte[] gzip = readAll(new GzipCompressingInputStream(trickle, Deflater.DEFAULT_COMPRESSION, 8 * KB, true),
                64 * KB);

        assertTrue(gzip.length > input.length, "compressed to " + gzip.length);
        assertArrayEquals(input, gunzip(gzip));
    }

    private static GzipCompressingInputStream skipping(byte[] input) {
        return new GzipCompressingInputStream(new ByteArrayInputStream(input), Deflater.DEFAULT_COMPRESSION, 8 * KB,
                true);
    }

    @Test
    void failureOfTheSourceIsPassedOn() {
        InputStream in = new GzipCompressingInputStream(new BrokenInputStream(100 * KB), Deflater.DEFAULT_COMPRESSION,
                8 * KB);

        IOException e = assertThrows(IOException.class, () -> readAll(in, 64 * KB));
        assertEquals("connection reset", e.getMessage());
    }

    @Test
    void closeClosesTheSource() throws Exception {
        BrokenInputStream source = new BrokenInputStream(10);

        new GzipCompressingInputStream(source, Deflater.DEFAULT_COMPRESSION, 8 * KB).close();

        assertTrue(source.isClosed());
    }

    private static GzipCompressingInputStream compressing(byte[] input, int level) {
        return new GzipCompressingInputStream(new ByteArrayInputStream(input), level, 8 * KB);
    }

    private static byte[] readAll(InputStream in, int chunk) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (in) {
            byte[] buffer = new byte[chunk];
            for (int n; (n = in.read(buffer)) != -1; ) {
                out.write(buffer, 0, n);
            }
        }
        return out.toByteArray();
    }

    static byte[] gunzip(byte[] gzip) throws IOException {
        try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(gzip))) {
            return in.readAllBytes();
        }
    }
}
