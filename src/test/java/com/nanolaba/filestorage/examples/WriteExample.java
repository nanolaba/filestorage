package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.plain.FileStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.zip.ZipEntry;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Content produced by the application, written straight into the storage, as the README shows it.
 */
class WriteExample {

    @TempDir
    Path root;

    @Test
    void zipWrittenIntoTheStorage() throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.init();

        // nrg:begin:write
        SaveResult result = storage.write(8L, out -> {
            try (ZipOutputStream zip = new ZipOutputStream(out)) {   // may close the stream it is given
                zip.putNextEntry(new ZipEntry("report.csv"));
                zip.write("date;amount\n2026-12-09;100\n".getBytes(StandardCharsets.UTF_8));
                zip.closeEntry();
            }
        });
        // nrg:end:write

        assertEquals(storage.size(8L), result.getBytesSaved());
        try (ZipInputStream zip = new ZipInputStream(storage.readAsStream(8L))) {
            assertEquals("report.csv", zip.getNextEntry().getName());
            assertEquals("date;amount\n2026-12-09;100\n", new String(zip.readAllBytes(), StandardCharsets.UTF_8));
        }
    }
}
