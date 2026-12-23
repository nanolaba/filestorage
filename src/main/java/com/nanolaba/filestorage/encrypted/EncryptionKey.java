package com.nanolaba.filestorage.encrypted;

import javax.crypto.Mac;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Objects;

/**
 * A main key: it encrypts nothing itself, the keys of the files are derived from it.
 */
final class EncryptionKey {

    /**
     * The bytes of a key, of a salt and of what is derived from them: a block of HMAC-SHA256.
     */
    static final int LENGTH = 32;

    static final int ID_LENGTH = 8;

    private static final String HMAC = "HmacSHA256";
    private static final byte[] FILE_KEY = "filestorage file key".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] KEY_ID = "filestorage key id".getBytes(StandardCharsets.US_ASCII);

    private final byte[] key;
    private final String id;

    private EncryptionKey(byte[] key) {
        this.key = key;
        this.id = HexFormat.of().formatHex(hkdf(key, new byte[LENGTH], KEY_ID), 0, ID_LENGTH);
    }

    /**
     * The key from its Base64. A failure doesn't tell what was given: its message goes to a log.
     */
    static EncryptionKey parse(String base64) {
        Objects.requireNonNull(base64, "key");
        byte[] key;
        try {
            key = Base64.getDecoder().decode(base64.trim());
        } catch (IllegalArgumentException e) {
            key = new byte[0];
        }
        if (key.length != LENGTH) {
            throw new IllegalArgumentException(
                    "A key must be 32 random bytes in Base64, as `openssl rand -base64 32` makes them");
        }
        return new EncryptionKey(key);
    }

    /**
     * Tells the keys apart in the files, the log and the exceptions, in hex. It is derived from the key and doesn't
     * reveal it.
     */
    String id() {
        return id;
    }

    /**
     * The AES-256 key of the file with this salt.
     */
    SecretKey fileKey(byte[] salt) {
        return new SecretKeySpec(hkdf(key, salt, FILE_KEY), "AES");
    }

    /**
     * HKDF with SHA-256 (RFC 5869), of which 32 bytes need one block; the JDK has none before version 25.
     */
    static byte[] hkdf(byte[] key, byte[] salt, byte[] info) {
        byte[] block = Arrays.copyOf(info, info.length + 1);
        block[info.length] = 1;
        return hmac(hmac(salt, key), block);
    }

    private static byte[] hmac(byte[] key, byte[] data) {
        try {
            Mac mac = Mac.getInstance(HMAC);
            mac.init(new SecretKeySpec(key, HMAC));
            return mac.doFinal(data);
        } catch (GeneralSecurityException e) {
            // Every Java platform has HmacSHA256.
            throw new IllegalStateException(e);
        }
    }
}
