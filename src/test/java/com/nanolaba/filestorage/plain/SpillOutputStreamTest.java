package com.nanolaba.filestorage.plain;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SpillOutputStreamTest {

    @TempDir
    Path tempDir;

    @Test
    void aShortContentStaysInMemory() throws IOException {
        Path temp = tempDir.resolve("content.tmp");
        SpillOutputStream out = new SpillOutputStream(5, temp);
        out.write("123".getBytes(StandardCharsets.UTF_8));
        out.write('4');
        out.write("-5-".getBytes(StandardCharsets.UTF_8), 1, 1);

        assertFalse(Files.exists(temp));
        assertEquals("12345", text(out.content()));
        out.delete();
    }

    @Test
    void aLongerOneGoesToAFile() throws IOException {
        Path temp = tempDir.resolve("content.tmp");
        SpillOutputStream out = new SpillOutputStream(5, temp);
        out.write("12345".getBytes(StandardCharsets.UTF_8));
        assertFalse(Files.exists(temp));
        out.write('6');
        assertTrue(Files.exists(temp));
        out.write("789".getBytes(StandardCharsets.UTF_8));

        assertEquals("123456789", text(out.content()));
        out.delete();
        assertFalse(Files.exists(temp));
    }

    @Test
    void anUnfinishedFileIsDeletedToo() throws IOException {
        Path temp = tempDir.resolve("content.tmp");
        SpillOutputStream out = new SpillOutputStream(0, temp);
        out.write('1');

        out.delete();

        assertFalse(Files.exists(temp));
        assertThrows(IOException.class, () -> out.write(new byte[100_000]), "it is closed");
    }
}
