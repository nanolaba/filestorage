package com.nanolaba.filestorage.plain;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.zip.CRC32;

/**
 * The files of a {@link RecordStorage}: where the record of an id is and what its bytes are. This is the format on
 * disk.
 * <p>
 * A record holds the length of the content plus one in a byte, the content, zeros and in the last four bytes the
 * CRC-32 of all that. A record of zeros is no file, so a new data file and a hole in it have none. The size of a record
 * is a power of two up to 256, so a record never crosses a sector of the disk.
 */
record RecordFormat(int recordSize, int recordsPerFile) {

    private static final int LENGTH_SIZE = 1;

    /**
     * The longest content a record holds.
     */
    int capacity() {
        return recordSize - LENGTH_SIZE - Integer.BYTES;
    }

    /**
     * The number in the name of the data file with the record of the id.
     */
    long fileNumber(long id) {
        return Math.floorDiv(id, recordsPerFile);
    }

    /**
     * Where in its data file the record of the id begins.
     */
    long offset(long id) {
        return (long) Math.floorMod(id, recordsPerFile) * recordSize;
    }

    /**
     * The record of a content not longer than {@link #capacity()}.
     */
    byte[] encode(byte[] content) {
        ByteBuffer record = ByteBuffer.allocate(recordSize).put((byte) (content.length + 1)).put(content);
        return record.putInt(recordSize - Integer.BYTES, crc(record.array())).array();
    }

    /**
     * The content of a record that is not {@link #isEmpty empty}, or {@code null} if it is damaged.
     */
    byte[] decode(byte[] record) {
        int length = Byte.toUnsignedInt(record[0]) - 1;
        if (record.length < recordSize || length < 0 || length > capacity()
                || ByteBuffer.wrap(record).getInt(recordSize - Integer.BYTES) != crc(record)) {
            return null;
        }
        return Arrays.copyOfRange(record, LENGTH_SIZE, LENGTH_SIZE + length);
    }

    private int crc(byte[] record) {
        CRC32 crc = new CRC32();
        crc.update(record, 0, recordSize - Integer.BYTES);
        return (int) crc.getValue();
    }

    /**
     * Whether the bytes read at the place of a record are no file: zeros, or nothing at the end of the data file.
     */
    static boolean isEmpty(byte[] record) {
        return Arrays.equals(record, new byte[record.length]);
    }

    @Override
    public String toString() {
        return "records of " + recordSize + " bytes, " + recordsPerFile + " in a file";
    }
}
