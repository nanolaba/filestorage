package com.nanolaba.filestorage.util;

import java.io.InputStream;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

/**
 * The SHA-256 of what a storage saves, for {@link com.nanolaba.filestorage.SaveResult#getSha256()}.
 * <p>
 * Used by the storages of this library; not part of its API, and may change in any release.
 */
public final class Sha256 {

    private Sha256() {
    }

    /**
     * A new SHA-256 digest.
     *
     * @return the digest, empty
     */
    public static MessageDigest newDigest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            // Every Java platform has SHA-256.
            throw new IllegalStateException(e);
        }
    }

    /**
     * Passes the input through and hashes what is read from it.
     *
     * @param in the input
     * @return the stream to read instead of {@code in}; its digest is the SHA-256 of what was read
     */
    public static DigestInputStream digesting(InputStream in) {
        return new DigestInputStream(in, newDigest());
    }

    /**
     * Completes the hash of a digest, which is reset then.
     *
     * @param digest the digest of what was read or written
     * @return the hash in lowercase hex
     */
    public static String hex(MessageDigest digest) {
        return HexFormat.of().formatHex(digest.digest());
    }

    /**
     * The SHA-256 of an array.
     *
     * @param bytes the content
     * @return the hash in lowercase hex
     */
    public static String hex(byte[] bytes) {
        return HexFormat.of().formatHex(newDigest().digest(bytes));
    }
}
