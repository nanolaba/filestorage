package com.nanolaba.filestorage.plain;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The bytes of a record and its place, which are the format on disk: a change here makes stored data unreadable.
 */
class RecordFormatTest {

    private final RecordFormat format = new RecordFormat(16, 10);

    private static byte[] ascii(String s) {
        return s.getBytes(StandardCharsets.US_ASCII);
    }

    /**
     * The length plus one, the content, zeros up to the end and the CRC-32 of all that, big-endian; the CRC was
     * computed apart, with zlib.crc32 of Python.
     */
    @Test
    void theBytesOfARecord() {
        assertEquals("04313233" + "0000000000000000" + "ea8dc7de",
                HexFormat.of().formatHex(format.encode(ascii("123"))));
    }

    @Test
    void whatIsEncodedIsDecoded() {
        assertEquals(11, format.capacity());
        for (String content : new String[]{"", "1", "12345678901"}) {
            byte[] record = format.encode(ascii(content));

            assertEquals(16, record.length);
            assertFalse(RecordFormat.isEmpty(record), "an empty content is still a file");
            assertArrayEquals(ascii(content), format.decode(record));
        }
    }

    @Test
    void theLongestContentOfTheLargestRecord() {
        RecordFormat largest = new RecordFormat(256, 1);
        byte[] content = new byte[251];
        Arrays.fill(content, (byte) 0xff);

        assertEquals(251, largest.capacity());
        assertArrayEquals(content, largest.decode(largest.encode(content)));
    }

    @Test
    void aRecordOfZerosIsNoFile() {
        assertTrue(RecordFormat.isEmpty(new byte[16]));
        assertTrue(RecordFormat.isEmpty(new byte[0]));
        for (int i = 0; i < 16; i++) {
            byte[] record = new byte[16];
            record[i] = 1;
            assertFalse(RecordFormat.isEmpty(record), "byte " + i);
        }
    }

    @Test
    void anyChangedByteIsDamage() {
        byte[] record = format.encode(ascii("12345"));
        for (int i = 0; i < record.length; i++) {
            byte[] damaged = record.clone();
            damaged[i] ^= 0x40;
            assertNull(format.decode(damaged), "byte " + i);
        }
        assertNull(format.decode(Arrays.copyOf(record, 15)), "a record cut off");
    }

    /**
     * The CRC of the bytes is right, so only the length tells that they are no record.
     */
    @Test
    void aLengthThatDoesNotFitIsDamage() {
        assertNull(format.decode(HexFormat.of().parseHex("0d3132330000000000000000" + "7724fd4f")));
        assertNull(format.decode(HexFormat.of().parseHex("003132330000000000000000" + "e98bfca1")));
    }

    @Test
    void thePlaceFollowsFromTheId() {
        assertEquals(0L, format.fileNumber(0));
        assertEquals(0L, format.offset(0));
        assertEquals(0L, format.fileNumber(9));
        assertEquals(144L, format.offset(9));
        assertEquals(1L, format.fileNumber(10));
        assertEquals(0L, format.offset(10));
        assertEquals(-1L, format.fileNumber(-1));
        assertEquals(144L, format.offset(-1));
        assertEquals(-1L, format.fileNumber(-10));
        assertEquals(0L, format.offset(-10));
    }

    @Test
    void theOffsetMayExceedTwoGigabytes() {
        RecordFormat large = new RecordFormat(256, Integer.MAX_VALUE);

        assertEquals(256L * (Integer.MAX_VALUE - 1), large.offset(Integer.MAX_VALUE - 1));
    }
}
