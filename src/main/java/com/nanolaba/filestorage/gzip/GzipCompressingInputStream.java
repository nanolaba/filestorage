package com.nanolaba.filestorage.gzip;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;
import java.util.function.IntFunction;
import java.util.zip.CRC32;
import java.util.zip.Deflater;

/**
 * Reads a source and gives its gzip: the bytes read from this stream form a gzip file (RFC 1952) of the source.
 * <p>
 * The file ends with the size of the source: a gzip keeps it modulo 2^32, and one of 4,000,000 bytes or more also ends
 * with an empty member that holds the whole size, which {@link GzipProxyStorage#size} reads and other readers skip.
 * <p>
 * It compresses on the thread that reads it, a buffer at a time, so a storage can save a compressed copy of a stream
 * of any length without a second thread and without holding the file in memory. A failure of the source is thrown
 * to the reader, so the storage never sees the end of a truncated stream as the end of the file.
 * <p>
 * Closing this stream closes the source.
 */
public final class GzipCompressingInputStream extends InputStream {

    /**
     * ID1, ID2, the deflate method, no flags, no modification time, no extra flags, an unknown operating system.
     */
    private static final byte[] HEADER = {0x1f, (byte) 0x8b, Deflater.DEFLATED, 0, 0, 0, 0, 0, 0, (byte) 0xff};

    /**
     * A sample shorter than this tells too little; such a file is small enough to compress anyway.
     */
    private static final int MIN_SAMPLE = 4 * 1024;

    /**
     * A first buffer that compresses by less is taken for an already compressed file.
     */
    private static final int MIN_SAVING_PERCENT = 3;

    private final InputStream source;
    private final int compressionLevel;
    private final IntFunction<Deflater> deflaters;
    private Deflater deflater;
    private final CRC32 crc = new CRC32();
    private final byte[] input;
    private int filled;
    private byte[] trailer;
    private final byte[] singleByte = new byte[1];

    private long bytesRead;
    private int headerPosition;
    private int trailerPosition = -1;
    private boolean sourceFinished;
    private boolean sampled;
    private boolean closed;

    /**
     * A stream that compresses the whole source, compressible or not.
     *
     * @param source           the stream to compress; closed with this one
     * @param compressionLevel from {@link Deflater#NO_COMPRESSION} to {@link Deflater#BEST_COMPRESSION}, or
     *                         {@link Deflater#DEFAULT_COMPRESSION}
     * @param bufferSize       how many bytes of the source are read at once
     * @throws IllegalArgumentException if {@code bufferSize} is not positive or {@code compressionLevel} is not a
     *                                  level
     * @throws NullPointerException if {@code source} is {@code null}
     */
    public GzipCompressingInputStream(InputStream source, int compressionLevel, int bufferSize) {
        this(source, compressionLevel, bufferSize, false);
    }

    /**
     * A stream that can store an incompressible source without compressing it.
     *
     * @param source             the stream to compress; closed with this one
     * @param compressionLevel   from {@link Deflater#NO_COMPRESSION} to {@link Deflater#BEST_COMPRESSION}, or
     *                           {@link Deflater#DEFAULT_COMPRESSION}
     * @param bufferSize         how many bytes of the source are read at once
     * @param skipIncompressible whether to store the source without compressing it when its first buffer does not
     *                           compress by at least {@value #MIN_SAVING_PERCENT}%, as a JPEG, a ZIP or an office
     *                           document: deflating them costs CPU for nothing. The first buffer is then read whole
     *                           before any of it is compressed; one of less than 4 KB, from a short source or a small
     *                           {@code bufferSize}, is compressed anyway. The result is a standard gzip either way.
     * @throws IllegalArgumentException if {@code bufferSize} is not positive or {@code compressionLevel} is not a
     *                                  level
     * @throws NullPointerException if {@code source} is {@code null}
     */
    public GzipCompressingInputStream(InputStream source, int compressionLevel, int bufferSize,
                                      boolean skipIncompressible) {
        this(source, compressionLevel, bufferSize, skipIncompressible, level -> new Deflater(level, true));
    }

    /**
     * @param deflaters makes a raw deflater (no zlib wrapping) of the given level; a test sees that each one ends
     */
    GzipCompressingInputStream(InputStream source, int compressionLevel, int bufferSize, boolean skipIncompressible,
                               IntFunction<Deflater> deflaters) {
        if (bufferSize <= 0) {
            throw new IllegalArgumentException("The buffer size must be positive: " + bufferSize);
        }
        this.source = Objects.requireNonNull(source, "source");
        this.compressionLevel = compressionLevel;
        this.deflaters = deflaters;
        this.deflater = deflaters.apply(compressionLevel);
        this.input = new byte[bufferSize];
        this.sampled = !skipIncompressible || compressionLevel == Deflater.NO_COMPRESSION;
    }

    /**
     * How many bytes have been read from the source: the size of the uncompressed file once this stream ends.
     *
     * @return the number of bytes read from the source so far
     */
    public long getBytesRead() {
        return bytesRead;
    }

    @Override
    public int read() throws IOException {
        return read(singleByte, 0, 1) == -1 ? -1 : singleByte[0] & 0xFF;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        Objects.checkFromIndexSize(off, len, b.length);
        if (closed) {
            throw new IOException("Stream closed");
        }
        if (len == 0) {
            return 0;
        }

        // Copies nothing once the header is given.
        int n = Math.min(len, HEADER.length - headerPosition);
        System.arraycopy(HEADER, headerPosition, b, off, n);
        headerPosition += n;

        while (n < len && trailerPosition < 0) {
            n += deflater.deflate(b, off + n, len - n);
            if (deflater.finished()) {
                startTrailer();
            } else if (deflater.needsInput() && !sourceFinished) {
                if (n > 0) {
                    // Give what is compressed before waiting for the source.
                    return n;
                }
                fill();
            }
        }

        if (trailerPosition >= 0) {
            // Copies nothing once the trailer is given or the buffer is full.
            int count = Math.min(len - n, trailer.length - trailerPosition);
            System.arraycopy(trailer, trailerPosition, b, off + n, count);
            trailerPosition += count;
            n += count;
        }

        return n == 0 ? -1 : n;
    }

    private void fill() throws IOException {
        // A whole buffer, however the source gives its bytes: the blocks of a file that is only stored are as long as
        // what the deflater gets, and equal files must give equal gzips (a DeduplicatingStorage finds them so).
        // Not readNBytes(): ByteArrayInputStream and others override it with a single read.
        for (int n; filled < input.length && (n = source.read(input, filled, input.length - filled)) >= 0; ) {
            filled += n; // kept if the source fails now, for a reader that tries again
        }
        int count = filled;
        filled = 0;
        if (!sampled) {
            sampled = true;
            if (count >= MIN_SAMPLE && incompressible(input, count)) {
                // A new deflater, so the whole stream is stored: once deflate() has been called, as it has for the
                // header, even without input, zlib deflates the input given after setLevel() at the old level.
                deflater.end();
                deflater = deflaters.apply(Deflater.NO_COMPRESSION);
            }
        }
        if (count == 0) {
            sourceFinished = true;
            deflater.finish();
        } else {
            crc.update(input, 0, count);
            bytesRead += count;
            deflater.setInput(input, 0, count);
        }
    }

    /**
     * Whether the sample compresses by less than {@value #MIN_SAVING_PERCENT}%: deflates it into a buffer that
     * size and sees whether it fits.
     */
    private boolean incompressible(byte[] sample, int length) {
        Deflater trial = deflaters.apply(compressionLevel);
        try {
            trial.setInput(sample, 0, length);
            trial.finish();
            // With all the input given and finish() called, one deflate() finishes or fills the buffer.
            trial.deflate(new byte[(int) ((long) length * (100 - MIN_SAVING_PERCENT) / 100)]);
            return !trial.finished();
        } finally {
            trial.end();
        }
    }

    /**
     * The CRC-32 and the size modulo 2^32 of the uncompressed data, little-endian; after a lot of data also the member
     * with the whole size.
     */
    private void startTrailer() {
        byte[] member = GzipSize.needsMember(deflater.getBytesWritten()) ? GzipSize.member(bytesRead) : new byte[0];
        trailer = ByteBuffer.allocate(8 + member.length).order(ByteOrder.LITTLE_ENDIAN)
                .putInt((int) crc.getValue()).putInt((int) bytesRead).put(member).array();
        trailerPosition = 0;
        // The native memory of the deflater is not needed any more: free it now, not at close().
        deflater.end();
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            deflater.end();
            source.close();
        }
    }
}
