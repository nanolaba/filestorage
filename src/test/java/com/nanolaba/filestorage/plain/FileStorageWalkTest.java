package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.TestClock;
import com.nanolaba.filestorage.util.DayChanges;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Collectors;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The walk of the tree: one at a time for a root, stopped with the statistics, and what it counts.
 */
class FileStorageWalkTest {

    private static final Instant NOON = Instant.parse("2026-03-10T12:00:00Z");

    @TempDir
    Path tempDir;

    private static FileStorageInfo info(FileStorage storage) throws Exception {
        return FileStorageStatisticsTest.info(storage);
    }

    private void write(String name, String text, Instant modified) throws IOException {
        Path file = tempDir.resolve(name);
        Files.createDirectories(file.getParent());
        Files.writeString(file, text);
        Files.setLastModifiedTime(file, FileTime.from(modified));
    }

    private static <T> T onAnotherThread(Callable<T> task) throws Exception {
        ExecutorService thread = Executors.newSingleThreadExecutor();
        try {
            return thread.submit(task).get(5, TimeUnit.SECONDS);
        } finally {
            thread.shutdownNow();
        }
    }

    /**
     * Whether another thread may walk the root now.
     */
    private boolean rootIsFree() throws Exception {
        return onAnotherThread(() -> {
            ReentrantLock walking = FileStorage.walkLock(tempDir);
            if (!walking.tryLock()) {
                return false;
            }
            walking.unlock();
            return true;
        });
    }

    @Test
    void anExplicitWalkFreesTheRoot() throws Exception {
        FileStorage storage = FileStorageTest.fileStorage(tempDir);
        storage.save(1L, bytes("1"));

        storage.rebuild();

        assertTrue(rootIsFree());
        assertEquals(1L, storage.getStorageInfo().getFileCount());
    }

    @Test
    void anAutomaticWalkWalksAndFreesTheRoot() throws Exception {
        TestClock clock = new TestClock(NOON, ZoneOffset.UTC);
        write("1.dt", "1", NOON.minus(Duration.ofDays(1)));
        try (FileStorage storage = FileStorageStatisticsTest.tracked(tempDir, clock)) {
            FileStorageInfo info = info(storage);

            assertTrue(storage.rebuildUnlessWalking(info));

            assertEquals(NOON, info.getLastRebuild());
            assertEquals(1L, info.getFileCount());
            assertTrue(rootIsFree());
        }
    }

    @Test
    void anAutomaticWalkGivesWayToAnotherWalkOfTheRoot() throws Exception {
        TestClock clock = new TestClock(NOON, ZoneOffset.UTC);
        write("1.dt", "1", NOON.minus(Duration.ofDays(1)));
        ExecutorService other = Executors.newSingleThreadExecutor();
        try (FileStorage storage = FileStorageStatisticsTest.tracked(tempDir, clock)) {
            FileStorageInfo info = info(storage);
            other.submit(() -> FileStorage.walkLock(tempDir).lock()).get(5, TimeUnit.SECONDS);
            try {
                assertFalse(storage.rebuildUnlessWalking(info));
            } finally {
                other.submit(() -> FileStorage.walkLock(tempDir).unlock()).get(5, TimeUnit.SECONDS);
            }

            assertNull(info.getLastRebuild());
            assertEquals(0L, info.getFileCount());
            assertTrue(rootIsFree());
        } finally {
            other.shutdownNow();
        }
    }

    /**
     * Statistics closed before their walk starts: it stops at once, writes nothing and forgets what it counted, so a
     * change made after it is not taken for a change during a walk.
     */
    @Test
    void aWalkOfClosedStatisticsStopsWithoutCounting() throws Exception {
        TestClock clock = new TestClock(NOON, ZoneOffset.UTC);
        try (FileStorage storage = FileStorageStatisticsTest.tracked(tempDir, clock)) {
            FileStorageStatisticsTest.saveAt(storage, 1, "1", clock);
            FileStorageInfo info = info(storage);
            storage.close();

            List<LogEntry> entries;
            try (MemoryLogger memory = MemoryLogger.capture()) {
                assertTrue(storage.rebuildUnlessWalking(info));
                entries = memory.getEntries().stream()
                        .filter(entry -> entry.getSourceClass() == FileStorage.class)
                        .collect(Collectors.toList());
            }

            assertEquals(1, entries.size(), entries.toString());
            assertEquals(LogEntry.LogEntryLevel.DEBUG, entries.get(0).getLevel());
            assertEquals("The walk of the storage in " + tempDir + " has stopped: its statistics are closed",
                    entries.get(0).getFormattedMessage());
            assertNull(info.getLastRebuild());
            assertTrue(rootIsFree());

            storage.save(2L, bytes("22"));
            info.finishRebuild(clock.instant(), new DayChanges(), null);
            assertEquals(0L, info.getFileCount(), "the save after the stopped walk was counted for it");
        }
    }

    /**
     * A clock at noon that closes the statistics the first time a walk reads it while it visits a file.
     */
    private static final class ClosingClock extends Clock {

        volatile FileStorageInfo toClose;

        @Override
        public Instant instant() {
            FileStorageInfo info = toClose;
            if (info != null && visitingAFile()) {
                toClose = null;
                info.close();
            }
            return NOON;
        }

        private static boolean visitingAFile() {
            return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                    frame.getClassName().startsWith(FileStorage.class.getName())
                            && frame.getMethodName().equals("visitFile")));
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException();
        }
    }

    /**
     * Statistics closed while their walk visits a file: it stops at the next file, without a failure.
     */
    @Test
    void aWalkStopsAtTheNextFileOnceItsStatisticsAreClosed() throws Exception {
        write("1.dt", "1", NOON.minus(Duration.ofDays(1)));
        write("2.dt", "22", NOON.minus(Duration.ofDays(1)));
        ClosingClock clock = new ClosingClock();
        try (FileStorage storage = FileStorageStatisticsTest.tracked(tempDir, clock)) {
            FileStorageInfo info = info(storage);
            clock.toClose = info;

            List<LogEntry> entries;
            try (MemoryLogger memory = MemoryLogger.capture()) {
                assertTrue(storage.rebuildUnlessWalking(info));
                entries = memory.getEntries(FileStorage.class);
            }

            assertTrue(info.isClosed(), "the walk has visited a file");
            assertEquals(List.of("The walk of the storage in " + tempDir + " has stopped: its statistics are closed"),
                    entries.stream().map(LogEntry::getFormattedMessage).collect(Collectors.toList()));
            assertNull(info.getLastRebuild());
        }
    }

    /**
     * A file modified between the start of the walk and its visit was saved during the walk, by this instance or
     * another: the counters of the instance that saved it have it, and the walk doesn't count it again.
     */
    @Test
    void aFileOfTheTimeOfTheWalkIsLeftToTheCounters() throws Exception {
        TestClock clock = new TestClock(NOON, ZoneOffset.UTC);
        LocalDate today = LocalDate.of(2026, 3, 10);
        LocalDate yesterday = today.minusDays(1);
        write("1.dt", "1", NOON);
        write("2.dt", "22", NOON.minus(Duration.ofDays(1)));
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(tempDir.toString());
        storage.setClock(clock);
        storage.setStatisticsZone(ZoneOffset.UTC);
        storage.init();

        storage.rebuild();

        assertEquals(1L, storage.getStorageInfo().getFileCount());
        assertEquals(2L, storage.getStorageInfo().getTotalSize());
        List<DayInfo> days = storage.getStorageInfo().getDays(yesterday, today);
        assertEquals(List.of(1L, 0L), days.stream().map(DayInfo::addedFiles).collect(Collectors.toList()));
    }

    /**
     * The clock of Windows moves in steps of up to 16 ms: a file saved right before the walk would have the time of its
     * start and be left to the counters, which counted it before the walk began.
     */
    @Test
    void theWalkBeginsLaterThanTheFilesSavedBeforeIt() throws Exception {
        List<Instant> times = new ArrayList<>(List.of(NOON, NOON, NOON, NOON.plusMillis(16), NOON.plusSeconds(1)));
        write("1.dt", "1", NOON);
        try (FileStorage storage = FileStorageStatisticsTest.tracked(tempDir, Clock.systemUTC())) {
            storage.systemClock = () -> times.remove(0);

            storage.rebuild();

            assertEquals(List.of(NOON.plusSeconds(1)), times, "it waited for the next step of the clock and no longer");
            assertEquals(1L, storage.getStorageInfo().getFileCount());
        }
    }

    @Test
    void aFileDeletedDuringTheWalkIsSkipped() throws Exception {
        FileStorage.LayoutVisitor visitor = new FileStorage.LayoutVisitor(tempDir);
        AccessDeniedException denied = new AccessDeniedException("2.dt");

        assertEquals(FileVisitResult.CONTINUE,
                visitor.visitFileFailed(tempDir.resolve("1.dt"), new NoSuchFileException("1.dt")));
        assertSame(denied, assertThrows(IOException.class,
                () -> visitor.visitFileFailed(tempDir.resolve("2.dt"), denied)));
    }

    @Test
    void onlyTheDirectoriesOfTheLayoutAreWalked() {
        FileStorage.LayoutVisitor visitor = new FileStorage.LayoutVisitor(tempDir);

        assertEquals(FileVisitResult.CONTINUE, visitor.preVisitDirectory(tempDir, null));
        assertEquals(FileVisitResult.CONTINUE, visitor.preVisitDirectory(tempDir.resolve("123"), null));
        assertEquals(FileVisitResult.CONTINUE, visitor.preVisitDirectory(tempDir.resolve("-12"), null));
        assertEquals(FileVisitResult.CONTINUE, visitor.preVisitDirectory(tempDir.resolve("-"), null));
        assertEquals(FileVisitResult.SKIP_SUBTREE, visitor.preVisitDirectory(tempDir.resolve("statistics"), null));
        assertEquals(FileVisitResult.SKIP_SUBTREE, visitor.preVisitDirectory(tempDir.resolve("12a"), null));
    }
}
