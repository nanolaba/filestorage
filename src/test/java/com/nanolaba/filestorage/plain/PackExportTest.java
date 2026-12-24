package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.plain.PackRoots.damage;
import static com.nanolaba.filestorage.plain.PackRoots.names;
import static com.nanolaba.filestorage.plain.PackRoots.opened;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

class PackExportTest {

    @TempDir
    Path tempDir;

    private Path root;
    private Path target;

    @BeforeEach
    void create() throws Exception {
        root = tempDir.resolve("pack");
        target = tempDir.resolve("some/target");
        try (PackStorage storage = opened(root, 100)) {
            storage.save(1L, bytes("one"));
            storage.save(-22L, bytes("replaced"));
            storage.save(-22L, bytes("two"));
            storage.save(3L, bytes("deleted"));
            storage.delete(3L);
            storage.stage(4L, bytes("staged"));
        }
    }

    private Map<String, String> exported() throws IOException {
        Map<String, String> files = new TreeMap<>();
        for (String name : names(target)) {
            files.put(name, Files.readString(target.resolve(name)));
        }
        return files;
    }

    @Test
    void allFilesAreExported() throws Exception {
        assertEquals(2L, new PackExport(root).exportAll(target));

        assertEquals(Map.of("1", "one", "-22", "two"), exported());
    }

    @Test
    void oneFileIsExported() throws Exception {
        new PackExport(root).export(-22L, target);

        assertEquals(Map.of("-22", "two"), exported());

        StorageException e = assertThrows(StorageFileNotFoundException.class, () -> new PackExport(root).export(3L, target));
        assertEquals(3L, e.getFileId());
        assertEquals(Map.of("-22", "two"), exported());
    }

    /**
     * A file that is there may be the only good one.
     */
    @Test
    void nothingIsReplaced() throws Exception {
        Files.createDirectories(target);
        Files.writeString(target.resolve("1"), "mine");

        StorageException e = assertThrows(StorageException.class, () -> new PackExport(root).export(1L, target));

        assertEquals("Can't write the file 1 to " + target.resolve("1"), e.getMessage());
        assertEquals(1L, e.getFileId());
        assertInstanceOf(java.nio.file.FileAlreadyExistsException.class, e.getCause());
        assertEquals(Map.of("1", "mine"), exported());
    }

    /**
     * A backup may be mounted for reading only, and may be all there is.
     */
    @Test
    void theRootIsNotChanged() throws Exception {
        Files.delete(root.resolve("storage.lock"));
        Files.delete(root.resolve("000001.idx"));
        Files.write(root.resolve("some.tmp"), new byte[3]);
        try (var file = Files.newOutputStream(root.resolve("000002.pack"), java.nio.file.StandardOpenOption.APPEND)) {
            file.write(new byte[17]);
        }
        FileTime before = FileTime.from(Instant.parse("2020-01-01T00:00:00Z"));
        Set<String> names = names(root);
        for (String name : names) {
            Files.setLastModifiedTime(root.resolve(name), before);
        }

        new PackExport(root).exportAll(target);

        assertEquals(names, names(root));
        assertFalse(names.contains("storage.lock"));
        for (String name : names) {
            assertEquals(before, Files.getLastModifiedTime(root.resolve(name)), name);
        }
        assertEquals(2, exported().size());
    }

    /**
     * The others are what somebody with a damaged storage wants.
     */
    @Test
    void aDamagedFileIsLeftOut() throws Exception {
        damage(root.resolve("000001.pack"), 24 + 40);

        StorageException e = assertThrows(StorageException.class, () -> new PackExport(root).exportAll(target));

        assertEquals("1 of 2 files could not be exported, see the suppressed exceptions; the others are in " + target,
                e.getMessage());
        assertEquals(1, e.getSuppressed().length);
        assertEquals("The file for id '1' is damaged", e.getSuppressed()[0].getMessage());
        assertEquals(Map.of("-22", "two"), exported());
    }

    @Test
    void anotherDirectoryIsRefused() throws Exception {
        assertEquals("There is no PackStorage in " + tempDir,
                assertThrows(StorageException.class, () -> new PackExport(tempDir)).getMessage());

        StorageException e = assertThrows(StorageException.class, () -> new PackExport(tempDir.resolve("missing")));
        assertEquals("Can't read the storage in " + tempDir.resolve("missing"), e.getMessage());
        assertInstanceOf(IOException.class, e.getCause());
    }

    private static String main(String... args) throws StorageException {
        PrintStream console = System.out;
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        System.setOut(new PrintStream(out, true, StandardCharsets.UTF_8));
        try {
            PackExport.main(args);
        } finally {
            System.setOut(console);
        }
        return out.toString(StandardCharsets.UTF_8);
    }

    @Test
    void itRunsFromTheCommandLine() throws Exception {
        assertEquals("2 files exported to " + target + System.lineSeparator(), main(root.toString(), target.toString()));
        assertEquals(Map.of("1", "one", "-22", "two"), exported());

        target = tempDir.resolve("two");
        assertEquals("2 files exported to " + target + System.lineSeparator(),
                main(root.toString(), target.toString(), "-22", "1"));
        assertEquals(Map.of("1", "one", "-22", "two"), exported());

        target = tempDir.resolve("one");
        assertEquals("1 files exported to " + target + System.lineSeparator(),
                main(root.toString(), target.toString(), "1"));
        assertEquals(Map.of("1", "one"), exported());
    }

    @Test
    void theCommandLineIsExplained() throws Exception {
        String usage = "Usage: java -cp filestorage.jar:nanolog.jar com.nanolaba.filestorage.plain.PackExport "
                + "<root of the storage> <target directory> [id ...]" + System.lineSeparator();

        assertEquals(usage, main());
        assertEquals(usage, main(root.toString()));
        assertFalse(Files.exists(target));
    }
}
