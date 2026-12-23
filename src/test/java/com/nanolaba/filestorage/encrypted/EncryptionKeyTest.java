package com.nanolaba.filestorage.encrypted;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class EncryptionKeyTest {

    /**
     * Test cases 1 and 2 of RFC 5869: the first 32 bytes of their output.
     */
    @Test
    void theDerivationIsHkdf() {
        assertArrayEquals(HexFormat.of().parseHex("3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf"),
                EncryptionKey.hkdf(HexFormat.of().parseHex("0b".repeat(22)),
                        HexFormat.of().parseHex("000102030405060708090a0b0c"),
                        HexFormat.of().parseHex("f0f1f2f3f4f5f6f7f8f9")));
        assertArrayEquals(HexFormat.of().parseHex("b11e398dc80327a1c8e7f78c596a49344f012eda2d4efad8a050cc4c19afa97c"),
                EncryptionKey.hkdf(range(0x00, 80), range(0x60, 80), range(0xb0, 80)));
    }

    private static byte[] range(int from, int length) {
        byte[] bytes = new byte[length];
        for (int i = 0; i < length; i++) {
            bytes[i] = (byte) (from + i);
        }
        return bytes;
    }

    @Test
    void theIdOfAKeyTellsKeysApart() {
        assertEquals("25ffeb118e42fa28", EncryptionKey.parse(ByTheBook.KEY).id());
        assertEquals("25ffeb118e42fa28", EncryptionKey.parse(" " + ByTheBook.KEY + "\r\n").id(), "read from a file");
        assertEquals(16, EncryptionKey.parse(ByTheBook.OTHER_KEY).id().length());
        assertEquals(false, EncryptionKey.parse(ByTheBook.OTHER_KEY).id().equals("25ffeb118e42fa28"));
    }

    /**
     * The message goes to a log, so it doesn't show what was given.
     */
    @Test
    void anythingButThirtyTwoBytesInBase64IsRefused() {
        for (String key : Arrays.asList("", "secret", "${storage.key}", "AAAA", ByTheBook.KEY + "AAAA",
                "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> EncryptionKey.parse(key));

            assertEquals("A key must be 32 random bytes in Base64, as `openssl rand -base64 32` makes them",
                    e.getMessage());
            assertNull(e.getCause());
        }
        assertEquals("key", assertThrows(NullPointerException.class, () -> EncryptionKey.parse(null)).getMessage());
    }
}
