package com.nanolaba.filestorage.encrypted;

import javax.crypto.Cipher;
import javax.crypto.Mac;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Decrypts a stored file as the README describes the format, without a line of the library.
 */
final class ByTheBook {

    static final String KEY = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";
    static final String OTHER_KEY = "yMnKy8zNzs/Q0dLT1NXW19jZ2tvc3d7f4OHi4+Tl5uc=";
    static final int CHUNK = 65536;
    static final int HEADER = 48;

    private ByTheBook() {
    }

    static byte[] decrypt(byte[] stored, String base64Key, long id) throws GeneralSecurityException {
        byte[] key = Base64.getDecoder().decode(base64Key);
        byte[] header = Arrays.copyOf(stored, HEADER);
        assertEquals("NANOFSE\u0001", new String(header, 0, 8, StandardCharsets.ISO_8859_1));
        assertArrayEquals(Arrays.copyOf(hkdf(key, new byte[32], "filestorage key id"), 8),
                Arrays.copyOfRange(header, 8, 16));
        SecretKeySpec fileKey = new SecretKeySpec(
                hkdf(key, Arrays.copyOfRange(header, 16, 48), "filestorage file key"), "AES");

        ByteArrayOutputStream content = new ByteArrayOutputStream();
        int chunks = (stored.length - HEADER + CHUNK + 15) / (CHUNK + 16);
        for (int n = 0; n < chunks; n++) {
            int from = HEADER + n * (CHUNK + 16);
            int to = Math.min(from + CHUNK + 16, stored.length);
            byte[] nonce = ByteBuffer.allocate(12).putInt(0, 0).putLong(3, n)
                    .put(11, (byte) (n == chunks - 1 ? 1 : 0)).array();
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, fileKey, new GCMParameterSpec(128, nonce));
            cipher.updateAAD(header);
            cipher.updateAAD(ByteBuffer.allocate(8).putLong(id).array());
            content.writeBytes(cipher.doFinal(stored, from, to - from));
        }
        return content.toByteArray();
    }

    /**
     * RFC 5869 with SHA-256, for a key of 32 bytes.
     */
    private static byte[] hkdf(byte[] key, byte[] salt, String info) throws GeneralSecurityException {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(salt, "HmacSHA256"));
        byte[] pseudoRandomKey = mac.doFinal(key);
        mac.init(new SecretKeySpec(pseudoRandomKey, "HmacSHA256"));
        mac.update(info.getBytes(StandardCharsets.US_ASCII));
        return mac.doFinal(new byte[]{1});
    }
}
