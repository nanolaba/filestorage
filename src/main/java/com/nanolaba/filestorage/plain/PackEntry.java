package com.nanolaba.filestorage.plain;

import java.nio.ByteBuffer;
import java.util.zip.CRC32;

/**
 * The header of an entry in a segment of a {@link PackStorage}, 40 bytes, big-endian:
 * <pre>
 * 0  kind and three zeros    16 the offset of this entry       28 CRC-32 of the content
 * 4  length of the file      20 COMMIT: the segment and        32 four zeros
 * 8  id of the file          24 the offset of the staged file  36 CRC-32 of the salt of the segment and the above
 * </pre>
 * The content follows, then zeros up to a multiple of 8. The salt and the offset keep the inside of a stored file, which
 * may be a segment itself, from passing for an entry.
 */
record PackEntry(Kind kind, long id, int offset, int length, int targetSegment, int targetOffset, int contentCrc) {

    static final int HEADER_SIZE = 40;

    private static final int CRC_OFFSET = 36;

    /**
     * What an entry says; the numbers are part of the format.
     */
    enum Kind {
        /** 1: a content, the current version of the file. */
        FILE,
        /** 2: a content that is no version of the file until it is committed. */
        STAGED,
        /** 3: makes a staged content the current version. */
        COMMIT,
        /** 4: there is no such file any more. */
        DELETE;

        boolean hasContent() {
            return this == FILE || this == STAGED;
        }
    }

    static PackEntry content(Kind kind, long id, int offset, byte[] content) {
        return new PackEntry(kind, id, offset, content.length, 0, 0, crc(content));
    }

    static PackEntry commit(long id, int offset, PackLocation staged) {
        return new PackEntry(Kind.COMMIT, id, offset, staged.length(), staged.segment(), staged.offset(), 0);
    }

    static PackEntry delete(long id, int offset) {
        return new PackEntry(Kind.DELETE, id, offset, 0, 0, 0, 0);
    }

    private static int crc(byte[] content) {
        CRC32 crc = new CRC32();
        crc.update(content);
        return (int) crc.getValue();
    }

    private static int headerCrc(byte[] header, long salt) {
        CRC32 crc = new CRC32();
        crc.update(ByteBuffer.allocate(Long.BYTES).putLong(0, salt));
        crc.update(header, 0, CRC_OFFSET);
        return (int) crc.getValue();
    }

    /**
     * The entry whose header these bytes are, or {@code null} if they are none, or one of another place.
     */
    static PackEntry decode(byte[] header, int offset, long salt) {
        if (header.length < HEADER_SIZE) {
            return null;
        }
        ByteBuffer buffer = ByteBuffer.wrap(header);
        if (buffer.getInt(CRC_OFFSET) != headerCrc(header, salt) || buffer.getInt(16) != offset) {
            return null;
        }
        return new PackEntry(Kind.values()[header[0] - 1], buffer.getLong(8), offset, buffer.getInt(4),
                buffer.getInt(20), buffer.getInt(24), buffer.getInt(28));
    }

    byte[] encode(long salt) {
        return encode(salt, new byte[0]);
    }

    /**
     * The entry as it is written, with its content.
     */
    byte[] encode(long salt, byte[] content) {
        byte[] bytes = new byte[size(content.length)];
        ByteBuffer.wrap(bytes).put(0, (byte) (kind.ordinal() + 1)).putInt(4, length).putLong(8, id).putInt(16, offset)
                .putInt(20, targetSegment).putInt(24, targetOffset).putInt(28, contentCrc)
                .putInt(CRC_OFFSET, headerCrc(bytes, salt))
                .put(HEADER_SIZE, content);
        return bytes;
    }

    /**
     * What an entry with a content of this length takes.
     */
    static int size(int contentLength) {
        return HEADER_SIZE + contentLength + 7 & -8;
    }

    /**
     * Where the next entry begins.
     */
    int end() {
        return offset + size(kind.hasContent() ? length : 0);
    }

    boolean isContent(byte[] content) {
        return content.length == length && crc(content) == contentCrc;
    }

    PackLocation location(int segment) {
        return new PackLocation(segment, offset, length);
    }

    /**
     * The staged file that a {@link Kind#COMMIT} makes current.
     */
    PackLocation target() {
        return new PackLocation(targetSegment, targetOffset, length);
    }
}
