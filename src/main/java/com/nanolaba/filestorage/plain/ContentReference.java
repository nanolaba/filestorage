package com.nanolaba.filestorage.plain;

import java.nio.charset.StandardCharsets;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * What a {@link DeduplicatingStorage} keeps for an id: the SHA-256 of the content and its size, as text.
 */
record ContentReference(String sha256, long size) {

    /** The longest reference: a hash, a space and 18 digits. */
    static final int MAX_LENGTH = 64 + 1 + 18;

    private static final Pattern FORMAT = Pattern.compile("([0-9a-f]{64}) (\\d{1,18})");

    /**
     * The reference in these bytes, or {@code null} if they are none.
     */
    static ContentReference parse(byte[] bytes) {
        Matcher matcher = FORMAT.matcher(new String(bytes, StandardCharsets.UTF_8));
        return matcher.matches() ? new ContentReference(matcher.group(1), Long.parseLong(matcher.group(2))) : null;
    }

    byte[] toBytes() {
        return (sha256 + " " + size).getBytes(StandardCharsets.UTF_8);
    }
}
