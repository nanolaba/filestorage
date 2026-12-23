package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.FileTail;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.util.Arrays;
import java.util.zip.GZIPOutputStream;

import static com.nanolaba.filestorage.gzip.GzipCompressingInputStreamTest.gunzip;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GzipSizeTest {

    /**
     * The bytes are a format on the disk: they stay as they are.
     */
    @Test
    void theMemberHoldsTheSizeInItsExtraField() {
        byte[] expected = {
                0x1f, (byte) 0x8b, 8, 4, 0, 0, 0, 0, 0, (byte) 0xff,
                12, 0, 'F', 'S', 8, 0,
                0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01,
                3, 0,
                0, 0, 0, 0, 0, 0, 0, 0};

        assertArrayEquals(expected, GzipSize.member(0x0102030405060708L));
        assertEquals(GzipSize.TAIL_LENGTH, expected.length);
    }

    @Test
    void aMemberAfterTheDataAddsNothingToTheContent() throws Exception {
        ByteArrayOutputStream gzip = new ByteArrayOutputStream();
        try (GZIPOutputStream out = new GZIPOutputStream(gzip)) {
            out.write(new byte[]{1, 2, 3});
        }
        gzip.write(GzipSize.member(3));

        assertArrayEquals(new byte[]{1, 2, 3}, gunzip(gzip.toByteArray()));
    }

    @Test
    void onlyALargeFileNeedsAMember() {
        assertFalse(GzipSize.needsMember(3_999_999));
        assertTrue(GzipSize.needsMember(4_000_000));
    }

    @Test
    void theSizeIsThatOfTheMember() {
        assertEquals(5_000_000_000L, GzipSize.of(new FileTail(10_000_000L, GzipSize.member(5_000_000_000L))));
    }

    /**
     * The trailer holds the size modulo 2^32, so it is trusted while the file is too short to hold 4 GB: deflate
     * makes at most 1032 bytes of one.
     */
    @Test
    void theTrailerIsTrustedWhileTheFileCanNotHold4Gb() {
        assertEquals(4_161_790L, GzipSize.of(tail(4_161_790L, 4_161_790)));
        assertNull(GzipSize.of(tail(4_161_791L, 4_161_791)));
    }

    @Test
    void theSizeInTheTrailerIsUnsigned() {
        assertEquals(3_000_000_000L, GzipSize.of(tail(4_000_000L, (int) 3_000_000_000L)));
    }

    /**
     * A damaged trailer: no file of this length has so large a content.
     */
    @Test
    void aSizeLargerThanTheFileCanHoldIsNotTaken() {
        assertEquals(20L * 1032, GzipSize.of(tail(20, 20 * 1032)));
        assertNull(GzipSize.of(tail(20, 20 * 1032 + 1)));
        assertNull(GzipSize.of(new FileTail(5_000_000L, GzipSize.member(5_000_000L * 1032 + 1))));
    }

    /**
     * The trailer of the last of several members, as other tools write them: the file is too long for its content.
     */
    @Test
    void aSizeTooSmallForTheFileIsNotTaken() {
        assertEquals(100L, GzipSize.of(tail(264, 100)));
        assertNull(GzipSize.of(tail(265, 100)));
        assertNull(GzipSize.of(new FileTail(5_000_000L, GzipSize.member(-1))));
    }

    @Test
    void aFileShorterThanAGzipHasNoSize() {
        assertEquals(0L, GzipSize.of(new FileTail(20, new byte[20])));
        assertNull(GzipSize.of(new FileTail(19, new byte[19])));
        assertNull(GzipSize.of(new FileTail(0, new byte[0])));
    }

    /**
     * One changed byte anywhere but in the size, and the end is not a member: the last four bytes count then.
     */
    @Test
    void onlyAWholeMemberIsTaken() {
        for (int i = 0; i < GzipSize.TAIL_LENGTH; i++) {
            if (i < 16 || i >= 24) {
                byte[] bytes = GzipSize.member(5_000_000L);
                bytes[i] ^= 1;
                assertNull(GzipSize.of(new FileTail(5_000_000L, bytes)), "byte " + i);
            }
        }
    }

    /**
     * The end of a file of this length whose trailer holds this size.
     */
    private static FileTail tail(long fileSize, int size) {
        byte[] bytes = new byte[(int) Math.min(fileSize, GzipSize.TAIL_LENGTH)];
        Arrays.fill(bytes, (byte) 7);
        for (int i = 0; i < 4; i++) {
            bytes[bytes.length - 4 + i] = (byte) (size >> (8 * i));
        }
        return new FileTail(fileSize, bytes);
    }
}
