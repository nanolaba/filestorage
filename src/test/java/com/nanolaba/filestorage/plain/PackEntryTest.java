package com.nanolaba.filestorage.plain;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static com.nanolaba.filestorage.plain.PackEntry.Kind.COMMIT;
import static com.nanolaba.filestorage.plain.PackEntry.Kind.DELETE;
import static com.nanolaba.filestorage.plain.PackEntry.Kind.FILE;
import static com.nanolaba.filestorage.plain.PackEntry.Kind.STAGED;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The headers in the segments of a {@link PackStorage}.
 */
class PackEntryTest {

    private static final long SALT = 0x1122334455667788L;

    private static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void aHeaderIsReadBack() {
        PackEntry file = PackEntry.content(FILE, -5L, 24, utf8("123"));
        PackEntry staged = PackEntry.content(STAGED, Long.MAX_VALUE, 1 << 30, utf8(""));
        PackEntry commit = PackEntry.commit(7L, 72, new PackLocation(3, 24, 1000));
        PackEntry delete = PackEntry.delete(7L, 112);

        for (PackEntry entry : new PackEntry[]{file, staged, commit, delete}) {
            byte[] header = entry.encode(SALT);
            assertEquals(40, header.length);
            assertEquals(entry, PackEntry.decode(header, entry.offset(), SALT));
        }
    }

    /**
     * What is on the disks of users: a change of these bytes makes their files unreadable.
     */
    @Test
    void theFormatStays() {
        assertEquals("01000000" + "00000003" + "0000000000000007" + "00000018" + "00000000" + "00000000" + "884863d2"
                        + "00000000",
                hex(PackEntry.content(FILE, 7L, 24, utf8("123")).encode(SALT)).substring(0, 72));
        assertEquals("03000000" + "000003e8" + "0000000000000007" + "00000048" + "00000003" + "00000018" + "00000000"
                        + "00000000",
                hex(PackEntry.commit(7L, 72, new PackLocation(3, 24, 1000)).encode(SALT)).substring(0, 72));
        assertEquals(2, PackEntry.content(STAGED, 7L, 24, utf8("1")).encode(SALT)[0]);
        assertEquals(4, PackEntry.delete(7L, 24).encode(SALT)[0]);

        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
        crc.update(java.util.HexFormat.of().parseHex("1122334455667788"));
        byte[] header = PackEntry.delete(7L, 24).encode(SALT);
        crc.update(header, 0, 36);
        assertEquals(String.format("%08x", crc.getValue()), hex(header).substring(72));
    }

    private static String hex(byte[] bytes) {
        return java.util.HexFormat.of().formatHex(bytes);
    }

    @Test
    void anyOtherBytesAreNoHeader() {
        byte[] header = PackEntry.content(FILE, 7L, 24, utf8("123")).encode(SALT);
        for (int i = 0; i < header.length; i++) {
            byte[] damaged = header.clone();
            damaged[i] ^= 1;
            assertNull(PackEntry.decode(damaged, 24, SALT), "byte " + i);
        }
        assertNull(PackEntry.decode(new byte[40], 0, 0L));
        assertNull(PackEntry.decode(new byte[0], 24, SALT));
        assertNull(PackEntry.decode(java.util.Arrays.copyOf(header, 39), 24, SALT), "cut off");
    }

    /**
     * A user may store a segment of a storage as a file: what is inside it must never pass for an entry.
     */
    @Test
    void aHeaderOfAnotherPlaceOrSegmentIsNone() {
        byte[] header = PackEntry.content(FILE, 7L, 24, utf8("123")).encode(SALT);

        assertNull(PackEntry.decode(header, 32, SALT));
        assertNull(PackEntry.decode(header, 24, SALT + 1));
    }

    @Test
    void entriesBeginAtMultiplesOfEight() {
        assertEquals(24 + 40, PackEntry.content(FILE, 1L, 24, utf8("")).end());
        assertEquals(24 + 40 + 8, PackEntry.content(FILE, 1L, 24, utf8("1")).end());
        assertEquals(24 + 40 + 8, PackEntry.content(STAGED, 1L, 24, utf8("12345678")).end());
        assertEquals(24 + 40 + 16, PackEntry.content(FILE, 1L, 24, utf8("123456789")).end());
        assertEquals(24 + 40, PackEntry.delete(1L, 24).end());
        assertEquals(24 + 40, PackEntry.commit(1L, 24, new PackLocation(1, 1000, 500)).end(), "its content is elsewhere");
        assertEquals(48L, PackEntry.size(8));
    }

    @Test
    void aContentIsCheckedByItsChecksum() {
        PackEntry entry = PackEntry.content(FILE, 7L, 24, utf8("123"));

        assertTrue(entry.isContent(utf8("123")));
        assertFalse(entry.isContent(utf8("124")));
        assertFalse(entry.isContent(utf8("12")));
    }

    @Test
    void theWholeEntryIsWrittenAtOnce() {
        PackEntry entry = PackEntry.content(FILE, 7L, 24, utf8("123"));

        byte[] bytes = entry.encode(SALT, utf8("123"));

        assertEquals(48, bytes.length);
        assertArrayEquals(entry.encode(SALT), java.util.Arrays.copyOf(bytes, 40));
        assertEquals("123\0\0\0\0\0", new String(bytes, 40, 8, StandardCharsets.UTF_8));
        assertEquals(new PackLocation(5, 24, 3), entry.location(5));
        assertEquals(new PackLocation(3, 24, 1000), PackEntry.commit(7L, 72, new PackLocation(3, 24, 1000)).target());
    }
}
