package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.FileTail;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;

/**
 * The size of the content of a gzip file, kept at the end of the file.
 * <p>
 * Every gzip ends with the size of its content modulo 2^32, which is the size itself while the file is too short to
 * hold 4 GB. A longer file gets the whole size after its data: an empty gzip member with the size in its extra field.
 * A gzip may have several members and extra fields (RFC 1952), so every reader gives the same content with it.
 */
final class GzipSize {

    /**
     * How much of the end of a file {@link #of} needs: the length of a {@link #member}.
     */
    static final int TAIL_LENGTH = 34;

    /**
     * Deflate makes at most this many bytes of one: 258 of two bits.
     */
    private static final long MAX_RATIO = 1032;

    /**
     * The longest file that can't hold 4 GB, whatever its content.
     */
    private static final long LONGEST_WITH_EXACT_TRAILER = (1L << 32) / MAX_RATIO;

    /**
     * Compressed data of this length or more is followed by a member. Together with a header and a trailer, shorter
     * data is still under {@link #LONGEST_WITH_EXACT_TRAILER}.
     */
    private static final long MIN_WITH_MEMBER = 4_000_000;

    /**
     * A header, an empty block and a trailer.
     */
    private static final int SHORTEST_GZIP = 20;

    /**
     * Part of the format on the disk. The header has the flag of an extra field; the field has one subfield, FS, of
     * 8 bytes; then come an empty block, its CRC and its size.
     */
    private static final byte[] MEMBER = {
            0x1f, (byte) 0x8b, 8, 4, 0, 0, 0, 0, 0, (byte) 0xff,
            12, 0, 'F', 'S', 8, 0,
            0, 0, 0, 0, 0, 0, 0, 0,
            3, 0,
            0, 0, 0, 0, 0, 0, 0, 0};

    private static final int SIZE_POSITION = 16;

    private GzipSize() {
    }

    /**
     * Whether a file with this much compressed data needs a {@link #member} after it.
     */
    static boolean needsMember(long compressedBytes) {
        return compressedBytes >= MIN_WITH_MEMBER;
    }

    /**
     * The empty member that holds the size of the content before it.
     */
    static byte[] member(long size) {
        byte[] member = MEMBER.clone();
        littleEndian(member).putLong(SIZE_POSITION, size);
        return member;
    }

    /**
     * The size of the content of a gzip file by the end of the file, or {@code null} if the end doesn't tell it: the
     * file is long and has no {@link #member}, as those of the versions before 1.1, or the size there can't be that of
     * a file of this length, because the file is damaged or another tool wrote it with several members. That catches
     * most of such files, not all: the size of a last member that is most of the file passes for the size of the whole.
     */
    static Long of(FileTail tail) {
        byte[] bytes = tail.bytes();
        long size;
        if (bytes.length == TAIL_LENGTH && Arrays.equals(bytes, member(sizeInMember(bytes)))) {
            size = sizeInMember(bytes);
        } else if (bytes.length >= SHORTEST_GZIP && tail.fileSize() <= LONGEST_WITH_EXACT_TRAILER) {
            size = Integer.toUnsignedLong(littleEndian(bytes).getInt(bytes.length - Integer.BYTES));
        } else {
            return null;
        }
        // Stored without compressing, a file is a little longer than its content, never twice as long.
        boolean possible = size <= tail.fileSize() * MAX_RATIO && tail.fileSize() <= 2 * size + 64;
        return possible ? size : null;
    }

    private static long sizeInMember(byte[] member) {
        return littleEndian(member).getLong(SIZE_POSITION);
    }

    private static ByteBuffer littleEndian(byte[] bytes) {
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
    }
}
