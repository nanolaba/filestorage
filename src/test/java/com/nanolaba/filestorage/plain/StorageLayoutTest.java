package com.nanolaba.filestorage.plain;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StorageLayoutTest {

    @TempDir
    Path root;

    private static final StorageLayout DT_3 = new StorageLayout("dt", 3);

    private void file(String path) throws IOException {
        Path file = root.resolve(path);
        Files.createDirectories(file.getParent());
        Files.writeString(file, "x");
    }

    private void layoutFile(String text) throws IOException {
        Files.writeString(root.resolve(StorageLayout.FILENAME), text);
    }

    private static String relative(String first, String... more) {
        return Path.of(first, more).toString();
    }

    @Test
    void theSettingsAreKept() {
        StorageLayout layout = new StorageLayout("gz", 4);

        assertEquals("gz", layout.getDatafileExtension());
        assertEquals(4, layout.getMaxSubdirNameLength());
        assertEquals("files *.gz in directories of 4 digits", layout.toString());
        assertThrows(NullPointerException.class, () -> new StorageLayout(null, 3));
    }

    @Test
    void layoutsAreEqualByTheirSettings() {
        StorageLayout layout = new StorageLayout("dt", 3);

        assertEquals(layout, layout);
        assertEquals(DT_3, layout);
        assertEquals(DT_3.hashCode(), layout.hashCode());
        assertNotEquals(new StorageLayout("gz", 3), layout);
        assertNotEquals(new StorageLayout("dt", 2), layout);
        assertNotEquals(new StorageLayout("dt", 3).hashCode(), new StorageLayout("gz", 3).hashCode());
        assertFalse(layout.equals("files *.dt in directories of 3 digits"));
        assertFalse(layout.equals(null));
    }

    @Test
    void aRootWithoutTheFileHasNoLayout() throws Exception {
        assertNull(StorageLayout.read(root));
    }

    @Test
    void theWrittenLayoutIsReadBack() throws Exception {
        new StorageLayout("gz", 2).write(root);
        new StorageLayout("tar.gz", 5).write(root);

        assertEquals(new StorageLayout("tar.gz", 5), StorageLayout.read(root));
        try (Stream<Path> files = Files.list(root)) {
            assertEquals(List.of(StorageLayout.FILENAME),
                    files.map(file -> file.getFileName().toString()).collect(Collectors.toList()),
                    "no temporary file is left");
        }
    }

    @Test
    void theValuesAreTrimmed() throws Exception {
        layoutFile("datafileExtension = gz \nmaxSubdirNameLength = 2 \n");

        assertEquals(new StorageLayout("gz", 2), StorageLayout.read(root));
    }

    @Test
    void aFileWithoutTheExtensionIsDamaged() throws Exception {
        layoutFile("maxSubdirNameLength=3\n");

        IOException e = assertThrows(IOException.class, () -> StorageLayout.read(root));

        assertEquals(root.resolve(StorageLayout.FILENAME) + " has no datafileExtension or maxSubdirNameLength",
                e.getMessage());
    }

    @Test
    void aFileWithoutTheLengthIsDamaged() throws Exception {
        layoutFile("datafileExtension=dt\n");

        assertThrows(IOException.class, () -> StorageLayout.read(root));
    }

    @Test
    void aLengthThatIsNotANumberIsDamaged() throws Exception {
        layoutFile("datafileExtension=dt\nmaxSubdirNameLength=three\n");

        IOException e = assertThrows(IOException.class, () -> StorageLayout.read(root));

        assertEquals(root.resolve(StorageLayout.FILENAME) + " has a damaged maxSubdirNameLength", e.getMessage());
        assertInstanceOf(NumberFormatException.class, e.getCause());
    }

    @Test
    void anEmptyRootDiffersFromNoLayout() throws Exception {
        assertNull(DT_3.differenceFromFiles(root));
    }

    @Test
    void dataFilesOfTheExtensionMatch() throws Exception {
        file("5.gz");
        file("6.dt");
        file("7.gz");

        assertNull(DT_3.differenceFromFiles(root));
    }

    @Test
    void dataFilesOfAnotherExtensionDiffer() throws Exception {
        file("5.gz");

        assertEquals("files like 5.gz", DT_3.differenceFromFiles(root));
    }

    @Test
    void directoriesOfAnotherLengthDiffer() throws Exception {
        file("12/3.dt");

        assertEquals("directories of 2 digits, like 12", DT_3.differenceFromFiles(root));
    }

    @Test
    void theFilesAreFoundDownOneBranch() throws Exception {
        file("123/456/7.gz");

        assertEquals("files like " + relative("123", "456", "7.gz"), DT_3.differenceFromFiles(root));
        assertNull(new StorageLayout("gz", 3).differenceFromFiles(root));
    }

    @Test
    void theBranchOfTheSmallestDirectoryIsWalked() throws Exception {
        file("200/1.dt");
        file("100/1.gz");
        file("300/1.dt");

        assertEquals("files like " + relative("100", "1.gz"), DT_3.differenceFromFiles(root));
        assertNull(new StorageLayout("gz", 3).differenceFromFiles(root));
    }

    @Test
    void aNegativeIdIsADirectoryOfTheLayout() throws Exception {
        file("-12/34.gz");

        assertEquals("files like " + relative("-12", "34.gz"), DT_3.differenceFromFiles(root));
    }

    @Test
    void anEmptyBranchTellsNothing() throws Exception {
        Files.createDirectories(root.resolve("123/456"));

        assertNull(DT_3.differenceFromFiles(root));
    }

    @Test
    void whatIsNotOfTheLayoutTellsNothing() throws Exception {
        file("statistics/2026.csv");
        file("filesizes/1.size");
        file("notes.txt");
        file("info.properties");
        file("123/4.gz.3k2j.tmp");
        file("5.gz.tmp");

        assertNull(DT_3.differenceFromFiles(root));
    }

    @Test
    void temporaryFilesDontTellTheLayout() throws Exception {
        file("4.gz.1a2b.tmp");
        file("123/5.dt");

        assertNull(DT_3.differenceFromFiles(root));
        assertTrue(Files.exists(root.resolve("4.gz.1a2b.tmp")));
    }
}
