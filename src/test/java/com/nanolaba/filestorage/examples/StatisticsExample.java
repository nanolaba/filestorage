package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.logging.LOG;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Statistics by day, as the README shows them.
 */
class StatisticsExample {

    @TempDir
    Path root;

    private static InputStream input(String text) {
        return new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void statisticsByDay() throws Exception {
        long files;
        long bytes;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            // nrg:begin:statistics
            try (FileStorage storage = new FileStorage()) {     // close() stops its threads
                storage.setRootDirectory(root.toString());
                storage.setTrackStatistics(true);
                storage.init();

                storage.save(1L, input("first"));
                storage.save(2L, input("second"));
                storage.save(2L, input("second, edited"));     // a replace: one removed, one added

                IStorageInfo info = storage.getStorageInfo();
                files = info.getFileCount();                   // 2
                bytes = info.getTotalSize();                   // 19
                LocalDate today = LocalDate.now(info.getZone());
                for (DayInfo day : info.getDays(today.minusDays(30), today)) {
                    LOG.info("{}: {} added, {} removed, {} files of {} bytes", day.date(),
                            day.addedFiles(), day.removedFiles(), day.files(), day.bytes());
                }
            }
            // nrg:end:statistics

            List<LogEntry> days = memory.getEntries(LogEntry.LogEntryLevel.INFO);
            assertEquals(1, days.stream().filter(e -> e.getSourceClass() == StatisticsExample.class).count(),
                    "only today: the storage was created today");
            assertTrue(memory.contains(LogEntry.LogEntryLevel.INFO, ": 3 added, 1 removed, 2 files of 19 bytes"),
                    memory.getMessages().toString());
        }
        assertEquals(2L, files);
        assertEquals(19L, bytes);
        assertTrue(Files.isDirectory(root.resolve("statistics")));
    }
}
