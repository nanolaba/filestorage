package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.SaveResult;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class HashingOutputStreamTest {

    /** SHA-256 of "123". */
    private static final String SHA_123 = "a665a45920422f9d417e4867efdc4fb8a04a1f3fff1fa07e998e86f7f7a27ae3";

    @Test
    void singleBytesAreCountedAndHashed() throws Exception {
        RecordingStream target = new RecordingStream();
        HashingOutputStream out = new HashingOutputStream(target);

        out.write('1');
        out.write('2');
        out.write('3');

        assertEquals("123", target.toString(StandardCharsets.US_ASCII));
        SaveResult result = out.result();
        assertEquals(3L, result.getBytesSaved());
        assertEquals(SHA_123, result.getSha256());
    }

    @Test
    void onlyThePartOfAnArrayGivenIsCountedAndHashed() throws Exception {
        RecordingStream target = new RecordingStream();
        HashingOutputStream out = new HashingOutputStream(target);

        out.write("x123y".getBytes(StandardCharsets.US_ASCII), 1, 3);

        assertEquals("123", target.toString(StandardCharsets.US_ASCII));
        assertEquals(3L, out.result().getBytesSaved());
    }

    @Test
    void flushReachesTheTargetUntilTheStreamIsClosed() throws Exception {
        RecordingStream target = new RecordingStream();
        HashingOutputStream out = new HashingOutputStream(target);

        out.flush();
        assertEquals(1, target.flushes);

        out.close();
        assertEquals(2, target.flushes, "closing flushes the target");
        assertFalse(target.closed, "and leaves it open");

        out.flush();
        out.close();
        assertEquals(2, target.flushes, "a closed stream flushes nothing");
    }

    @Test
    void writingToAClosedStreamFails() throws Exception {
        RecordingStream target = new RecordingStream();
        HashingOutputStream out = new HashingOutputStream(target);
        out.close();

        assertThrows(IOException.class, () -> out.write('1'));
        assertThrows(IOException.class, () -> out.write(new byte[]{1, 2}, 0, 2));
        assertEquals(0, target.size());
        assertEquals(0L, out.result().getBytesSaved());
    }

    private static final class RecordingStream extends ByteArrayOutputStream {

        int flushes;
        boolean closed;

        @Override
        public void flush() {
            flushes++;
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
