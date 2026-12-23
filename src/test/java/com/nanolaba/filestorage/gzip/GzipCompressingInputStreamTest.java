package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.TestStreams.BrokenInputStream;
import com.nanolaba.filestorage.TestStreams.PseudoRandomInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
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

    /**
     * Random bytes are only stored, in blocks as long as what the deflater gets at once: that must not depend on how the
     * source gives them.
     */
    @Test
    void equalFilesGiveEqualGzipsHoweverTheyAreRead() throws Exception {
        byte[] input = new PseudoRandomInputStream(300 * KB, 7).readAllBytes();
        byte[] expected = readAll(skipping(input), 64 * KB);

        for (int most : new int[]{1, 1000, 8 * KB - 1}) {
            InputStream portions = new FilterInputStream(new ByteArrayInputStream(input)) {
                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    return super.read(b, off, Math.min(len, most));
                }
            };

            assertArrayEquals(expected, readAll(new GzipCompressingInputStream(portions, Deflater.DEFAULT_COMPRESSION,
                    8 * KB, true), 64 * KB));
        }
    }

    /**
     * A reader that tries again after a failure must not get a gzip without the bytes read before it.
     */
    @Test
    void nothingIsLostWhenTheSourceFailsOnce() throws Exception {
        byte[] input = compressibleText(20 * KB, 3);
        InputStream flaky = new FilterInputStream(new ByteArrayInputStream(input)) {
            private int reads;

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                if (++reads % 3 == 0) {
                    throw new IOException("try again");
                }
                return super.read(b, off, Math.min(len, 1000));
            }
        };
        InputStream in = new GzipCompressingInputStream(flaky, Deflater.DEFAULT_COMPRESSION, 8 * KB);
        ByteArrayOutputStream gzip = new ByteArrayOutputStream();
        int failures = 0;
        while (true) {
            int b;
            try {
                b = in.read();
            } catch (IOException e) {
                failures++;
                continue;
            }
            if (b == -1) {
                break;
            }
            gzip.write(b);
        }

        assertTrue(failures > 5, "failed " + failures + " times");
        assertArrayEquals(input, gunzip(gzip.toByteArray()));
    }

    @Test
    void closeClosesTheSource() throws Exception {
        BrokenInputStream source = new BrokenInputStream(10);

        new GzipCompressingInputStream(source, Deflater.DEFAULT_COMPRESSION, 8 * KB).close();

        assertTrue(source.isClosed());
    }

    /**
     * The sample decides only from {@value MIN_SAMPLE} bytes up: a shorter one is compressed whatever it is. This one
     * saves about 2% when compressed, less than the 3% that pay for compressing.
     */
    @Test
    void aSampleOfTheMinimumSizeThatSavesTooLittleIsStored() throws Exception {
        byte[] sample = littleSaving(MIN_SAMPLE);
        byte[] shorter = littleSaving(MIN_SAMPLE - 1);

        byte[] stored = readAll(skipping(sample), 64 * KB);
        byte[] compressed = readAll(skipping(shorter), 64 * KB);

        assertTrue(stored.length > sample.length, "compressed to " + stored.length);
        assertTrue(compressed.length < shorter.length, "stored as " + compressed.length);
        assertArrayEquals(sample, gunzip(stored));
        assertArrayEquals(shorter, gunzip(compressed));
    }

    private static final int MIN_SAMPLE = 4 * KB;

    /** Random bytes and then 120 zeros. */
    private static byte[] littleSaving(int size) throws IOException {
        byte[] bytes = new byte[size];
        int random = size - 120;
        System.arraycopy(new PseudoRandomInputStream(random, 3).readAllBytes(), 0, bytes, 0, random);
        return bytes;
    }

    /**
     * The native memory of a deflater is freed as soon as it is not needed: when the gzip ends, after a sample, and
     * when the stream is closed before its end.
     */
    @Test
    void everyDeflaterEndsWhenItIsNotNeeded() throws Exception {
        List<TrackedDeflater> deflaters = new ArrayList<>();
        byte[] input = compressibleText(100 * KB, 6);
        GzipCompressingInputStream in = new GzipCompressingInputStream(new ByteArrayInputStream(input),
                Deflater.DEFAULT_COMPRESSION, 8 * KB, true, level -> tracked(deflaters, level));

        byte[] gzip = in.readAllBytes();

        assertArrayEquals(input, gunzip(gzip));
        assertEquals(2, deflaters.size(), "the stream and the sample");
        assertTrue(deflaters.get(0).ended, "the deflater of the stream ends with the gzip, before close()");
        assertTrue(deflaters.get(1).ended, "the deflater of the sample");
    }

    /**
     * An incompressible sample replaces the deflater of the stream by one that stores: the one replaced ends.
     */
    @Test
    void theDeflaterReplacedByAStoringOneEnds() throws Exception {
        List<TrackedDeflater> deflaters = new ArrayList<>();
        byte[] input = startsIncompressible(8 * KB, 100 * KB);
        GzipCompressingInputStream in = new GzipCompressingInputStream(new ByteArrayInputStream(input),
                Deflater.DEFAULT_COMPRESSION, 8 * KB, true, level -> tracked(deflaters, level));

        byte[] gzip = in.readAllBytes();

        assertArrayEquals(input, gunzip(gzip));
        assertEquals(List.of(Deflater.DEFAULT_COMPRESSION, Deflater.DEFAULT_COMPRESSION, Deflater.NO_COMPRESSION),
                deflaters.stream().map(d -> d.level).collect(Collectors.toList()), "the stream, the sample, the store");
        assertTrue(deflaters.stream().allMatch(d -> d.ended));
    }

    /**
     * Not a byte of an incompressible file is deflated, the first buffer included: every block is stored.
     */
    @Test
    void theFirstBufferOfAnIncompressibleInputIsStoredToo() throws Exception {
        byte[] input = littleSaving(MIN_SAMPLE);

        byte[] gzip = readAll(skipping(input), 3);

        assertEquals(0, (gzip[10] >> 1) & 3, "the type of the first block: stored");
        assertArrayEquals(input, gunzip(gzip));
    }

    @Test
    void closingEndsTheDeflaterAndClosesTheSource() throws Exception {
        List<TrackedDeflater> deflaters = new ArrayList<>();
        BrokenInputStream source = new BrokenInputStream(10);
        GzipCompressingInputStream in = new GzipCompressingInputStream(source, Deflater.DEFAULT_COMPRESSION, 8 * KB,
                false, level -> tracked(deflaters, level));

        in.close();
        in.close();

        assertTrue(source.isClosed());
        assertEquals(1, deflaters.size());
        assertTrue(deflaters.get(0).ended);
        assertEquals(1, deflaters.get(0).ends, "a second close() does nothing");
    }

    @Test
    void aClosedStreamCanNotBeRead() throws Exception {
        GzipCompressingInputStream in = compressing(new byte[10], Deflater.DEFAULT_COMPRESSION);
        in.close();

        assertEquals("Stream closed", assertThrows(IOException.class, () -> in.read(new byte[10], 0, 10)).getMessage());
        assertThrows(IOException.class, in::read);
    }

    @Test
    void readingNoBytesGivesNoBytes() throws Exception {
        byte[] input = compressibleText(100, 7);
        GzipCompressingInputStream in = compressing(input, Deflater.DEFAULT_COMPRESSION);

        assertEquals(0, in.read(new byte[10], 5, 0));
        byte[] gzip = in.readAllBytes();
        assertEquals(0, in.read(new byte[10], 5, 0), "at the end too");

        assertArrayEquals(input, gunzip(gzip));
    }

    @Test
    void theRangeOfTheBufferIsChecked() {
        GzipCompressingInputStream in = compressing(new byte[10], Deflater.DEFAULT_COMPRESSION);

        assertThrows(IndexOutOfBoundsException.class, () -> in.read(new byte[10], 8, 3));
    }

    @Test
    void theBufferSizeMustBePositive() throws Exception {
        byte[] input = compressibleText(100, 8);

        assertThrows(IllegalArgumentException.class, () -> new GzipCompressingInputStream(
                new ByteArrayInputStream(input), Deflater.DEFAULT_COMPRESSION, 0));
        assertArrayEquals(input, gunzip(readAll(new GzipCompressingInputStream(new ByteArrayInputStream(input),
                Deflater.DEFAULT_COMPRESSION, 1), 64 * KB)));
    }

    /**
     * A source may give nothing for a while and then go on, as a non-blocking one does: the sample waits for it.
     */
    @Test
    void aSourceThatGivesNothingForAWhileIsReadOn() throws Exception {
        byte[] input = startsIncompressible(8 * KB, 100 * KB);
        InputStream hesitating = new ByteArrayInputStream(input) {
            private int calls;

            @Override
            public synchronized int read(byte[] b, int off, int len) {
                return calls++ % 2 == 0 ? 0 : super.read(b, off, Math.min(len, 1000));
            }
        };

        byte[] gzip = readAll(new GzipCompressingInputStream(hesitating, Deflater.DEFAULT_COMPRESSION, 8 * KB, true),
                64 * KB);

        assertArrayEquals(input, gunzip(gzip));
        assertTrue(gzip.length > input.length, "the random sample is stored, compressed to " + gzip.length);
    }

    /**
     * A large gzip ends with an empty member that holds the size, whatever the reads it is taken with.
     */
    @Test
    void aLargeGzipEndsWithTheSizeOfTheInput() throws Exception {
        byte[] input = new PseudoRandomInputStream(4_000_000, 9).readAllBytes();

        byte[] gzip = readAll(skipping(input), 64 * KB);
        byte[] inSmallReads = readAll(skipping(input), 7);

        assertArrayEquals(GzipSize.member(4_000_000), Arrays.copyOfRange(gzip, gzip.length - 34, gzip.length));
        assertArrayEquals(GzipSize.member(4_000_000),
                Arrays.copyOfRange(inSmallReads, inSmallReads.length - 34, inSmallReads.length));
        assertArrayEquals(input, gunzip(gzip));
        assertArrayEquals(input, gunzip(inSmallReads));
    }

    private static TrackedDeflater tracked(List<TrackedDeflater> deflaters, int level) {
        TrackedDeflater deflater = new TrackedDeflater(level);
        deflaters.add(deflater);
        return deflater;
    }

    private static final class TrackedDeflater extends Deflater {

        final int level;
        boolean ended;
        int ends;

        TrackedDeflater(int level) {
            super(level, true);
            this.level = level;
        }

        @Override
        public void end() {
            ends++;
            ended = true;
            super.end();
        }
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
