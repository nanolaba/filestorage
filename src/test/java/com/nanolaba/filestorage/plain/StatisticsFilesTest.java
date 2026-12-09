package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.util.DayHistory;
import com.nanolaba.filestorage.util.DayRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StatisticsFilesTest {

    private static final ZoneId ZONE = ZoneOffset.UTC;
    private static final LocalDate TODAY = LocalDate.of(2026, 1, 2);

    @TempDir
    Path root;

    private StoredStatistics sample() {
        StoredStatistics stored = new StoredStatistics();
        stored.trackingSince = Instant.parse("2025-12-29T10:00:00Z");
        stored.lastRebuild = Instant.parse("2026-01-01T03:00:00Z");
        stored.lastFlush = Instant.parse("2026-01-02T08:30:00Z");
        stored.generation = 4;
        stored.history = new DayHistory(Instant.parse("2025-12-30T12:00:00Z"), LocalDate.of(2025, 12, 30), ZONE);
        stored.history.setOpening(7, 700);
        stored.history.put(LocalDate.of(2025, 12, 30), new DayRecord(3, 300, 1, 100, 0, 0, 1000, 400));
        stored.history.put(LocalDate.of(2025, 12, 31), new DayRecord(2, 200, 0, 0, 1, 100, -1, -1));
        stored.history.put(LocalDate.of(2026, 1, 1), new DayRecord(0, 0, 0, 0, 0, 0, -1, -1));
        stored.history.put(LocalDate.of(2026, 1, 2), new DayRecord(5, 50, 2, 20, 2, 20, 2000, 1500));
        return stored;
    }

    private List<String> lines(String year) throws IOException {
        return Files.readAllLines(root.resolve("statistics").resolve(year + ".csv"));
    }

    @Test
    void historyIsWrittenAndReadBack() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        StoredStatistics stored = sample();
        files.write(stored, Set.of(2025, 2026), TODAY);

        StoredStatistics read = files.read(ZONE);
        assertNotNull(read);
        assertFalse(read.damaged);
        assertEquals(stored.trackingSince, read.trackingSince);
        assertEquals(stored.lastRebuild, read.lastRebuild);
        assertEquals(stored.lastFlush, read.lastFlush);
        assertEquals(5, read.generation);
        assertEquals(stored.history.created(), read.history.created());
        assertEquals(7, read.history.openingFiles());
        assertEquals(700, read.history.openingBytes());
        assertEquals(LocalDate.of(2025, 12, 30), read.history.firstExactDay());
        assertEquals(stored.history.days(), read.history.days());
        assertEquals(stored.infoFiles, read.infoFiles);
        assertEquals(stored.infoBytes, read.infoBytes);
        assertEquals(5, files.generation());
    }

    @Test
    void readOfNothingGivesNull() throws IOException {
        assertNull(new StatisticsFiles(root).read(ZONE));
        assertEquals(-1, new StatisticsFiles(root).generation());
        assertNull(new StatisticsFiles(root).readInfoProperties());
    }

    @Test
    void eachYearHasItsOwnFileWithTheHeader() throws IOException {
        new StatisticsFiles(root).write(sample(), Set.of(2025, 2026), TODAY);

        assertEquals(3, lines("2025").size());
        assertEquals(3, lines("2026").size());
        assertEquals("date;added_files;added_bytes;removed_files;removed_bytes;files;bytes;volume_total;volume_free;"
                + "exact;kept_files;kept_bytes;gone_files;gone_bytes", lines("2025").get(0));
        assertTrue(lines("2025").get(1).startsWith("2025-12-30;"));
        assertEquals(14, lines("2026").get(1).split(";", -1).length);
    }

    @Test
    void onlyTheGivenYearsAreRewritten() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        StoredStatistics stored = sample();
        files.write(stored, Set.of(2025, 2026), TODAY);
        List<String> before = lines("2025");

        stored.history.put(LocalDate.of(2025, 12, 31), new DayRecord(9, 9, 9, 9, 9, 9, -1, -1));
        stored.history.put(LocalDate.of(2026, 1, 2), new DayRecord(9, 9, 9, 9, 9, 9, -1, -1));
        files.write(stored, Set.of(2026), TODAY);

        assertEquals(before, lines("2025"));
        assertTrue(lines("2026").get(2).endsWith(";9;9;9;9"));
    }

    @Test
    void derivedColumnsAreWrittenForPeople() throws IOException {
        new StatisticsFiles(root).write(sample(), Set.of(2025), TODAY);

        // 2025-12-30: added = kept + gone = 4 files and 400 bytes; files = opening 7 + 4
        assertEquals("2025-12-30;4;400;0;0;11;1100;1000;400;true;3;300;1;100", lines("2025").get(1));
        // 2025-12-31: added 2/200, removed 1/100, running total 11 + 2 - 1
        assertEquals("2025-12-31;2;200;1;100;12;1200;-1;-1;true;2;200;0;0", lines("2025").get(2));
    }

    @Test
    void aDamagedRowIsSkippedAndReported() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        files.write(sample(), Set.of(2025, 2026), TODAY);
        Path csv = root.resolve("statistics").resolve("2026.csv");
        List<String> rows = Files.readAllLines(csv);
        rows.set(1, "2026-01-01;x;1;1;1;1;1;1;1;true;1;1;1;1");
        Files.write(csv, rows);

        StoredStatistics read = files.read(ZONE);
        assertTrue(read.damaged);
        assertFalse(read.history.days().containsKey(LocalDate.of(2026, 1, 1)));
        assertTrue(read.history.days().containsKey(LocalDate.of(2026, 1, 2)));
    }

    @Test
    void malformedPropertiesFilesDoNotThrow() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        Files.createDirectories(root.resolve("statistics"));
        Files.writeString(root.resolve("statistics").resolve("statistics.properties"), "generation=\\u12G4\n");
        Files.writeString(root.resolve("info.properties"), "size=\\uZZZZ\n");

        StoredStatistics read = files.read(ZONE);
        assertNotNull(read);
        assertTrue(read.damaged);
        assertEquals(-1, files.generation());
        assertNull(files.readInfoProperties());
    }

    @Test
    void aDamagedCreatedFallsBackToTheEarliestRow() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        files.write(sample(), Set.of(2025, 2026), TODAY);
        Path properties = root.resolve("statistics").resolve("statistics.properties");
        Properties p = new Properties();
        try (InputStream in = Files.newInputStream(properties)) {
            p.load(in);
        }
        p.setProperty("created", "not a time");
        try (java.io.OutputStream out = Files.newOutputStream(properties)) {
            p.store(out, null);
        }

        StoredStatistics read = files.read(ZONE);
        assertTrue(read.damaged);
        assertEquals(Instant.parse("2025-12-30T00:00:00Z"), read.history.created());
        assertEquals(sample().history.days(), read.history.days());

        files.write(read, Set.of(2025, 2026), TODAY);
        StoredStatistics again = files.read(ZONE);
        assertEquals(sample().history.days(), again.history.days());
        assertEquals(3, lines("2025").size());
    }

    @Test
    void infoPropertiesKeepTheKeysOfEarlierVersions() throws IOException {
        new StatisticsFiles(root).write(sample(), Set.of(2025, 2026), TODAY);

        Properties properties = new Properties();
        try (InputStream in = Files.newInputStream(root.resolve("info.properties"))) {
            properties.load(in);
        }
        assertEquals(7 + 3 + 2 + 5, Long.parseLong(properties.getProperty("size")));
        assertEquals(700 + 300 + 200 + 50, Long.parseLong(properties.getProperty("totalsize")));
        assertEquals("02.01.2026 08:30:00", properties.getProperty("lastUpdate"));
        assertEquals(17, new StatisticsFiles(root).readInfoProperties()[0]);
    }

    @Test
    void instancesOfOneProcessShareTheLock() throws Exception {
        StatisticsFiles first = new StatisticsFiles(root);
        StatisticsFiles second = new StatisticsFiles(root.resolve(".").normalize());
        CountDownLatch inside = new CountDownLatch(1);
        AtomicBoolean firstStillInside = new AtomicBoolean(true);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Boolean> a = pool.submit(() -> first.locked(() -> {
                inside.countDown();
                sleep(300);
                firstStillInside.set(false);
                return true;
            }));
            inside.await();
            Future<Boolean> b = pool.submit(() -> second.locked(() -> !firstStillInside.get()));
            assertTrue(a.get(10, TimeUnit.SECONDS));
            assertTrue(b.get(10, TimeUnit.SECONDS), "the second waited for the first");
        } finally {
            pool.shutdownNow();
        }
        assertEquals("again", first.locked(() -> first.locked(() -> "again")));
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    void temporaryFilesAreDeleted() throws IOException {
        Path directory = Files.createDirectories(root.resolve("statistics"));
        Files.writeString(directory.resolve("2026.csv.1a.tmp"), "x");
        Files.writeString(directory.resolve("statistics.properties.2b.tmp"), "x");
        Files.writeString(directory.resolve("2026.csv"), "keep");

        new StatisticsFiles(root).deleteTemporaryFiles();

        assertFalse(Files.exists(directory.resolve("2026.csv.1a.tmp")));
        assertFalse(Files.exists(directory.resolve("statistics.properties.2b.tmp")));
        assertTrue(Files.exists(directory.resolve("2026.csv")));
    }

    private Path statistics() {
        return root.resolve("statistics");
    }

    private void writeProperties(String text) throws IOException {
        Files.createDirectories(statistics());
        Files.writeString(statistics().resolve("statistics.properties"), text);
    }

    private Properties readProperties() throws IOException {
        Properties properties = new Properties();
        try (InputStream in = Files.newInputStream(statistics().resolve("statistics.properties"))) {
            properties.load(in);
        }
        return properties;
    }

    /**
     * The lock of the file keeps other processes out, which a lock in memory can't; the JVM refuses a second lock of
     * the same file, so the nested call must not take it again.
     */
    @Test
    void theFileIsLockedOnceForANestedCall() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);

        String result = files.locked(() -> {
            try (FileChannel channel = FileChannel.open(statistics().resolve("statistics.lock"),
                    StandardOpenOption.WRITE)) {
                assertThrows(OverlappingFileLockException.class, channel::tryLock, "the file is locked");
            }
            return files.locked(() -> "nested");
        });

        assertEquals("nested", result);
        try (FileChannel channel = FileChannel.open(statistics().resolve("statistics.lock"),
                StandardOpenOption.WRITE);
             FileLock lock = channel.tryLock()) {
            assertNotNull(lock, "the lock is released");
        }
    }

    @Test
    void statisticsWithoutTheOptionalTimesAreWrittenAndReadBack() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        StoredStatistics stored = new StoredStatistics();
        stored.history = new DayHistory(Instant.parse("2026-01-02T00:00:00Z"), null, ZONE);
        Instant before = Instant.now().truncatedTo(ChronoUnit.SECONDS);

        files.write(stored, Set.of(2026), TODAY);

        Properties properties = readProperties();
        for (String key : new String[]{"trackingSince", "lastRebuild", "walkClaimed", "lastFlush"}) {
            assertFalse(properties.containsKey(key), key);
        }
        StoredStatistics read = files.read(ZONE);
        assertFalse(read.damaged);
        assertNull(read.trackingSince);
        assertNull(read.lastRebuild);
        assertNull(read.walkClaimed);
        assertNull(read.lastFlush);
        assertNull(read.history.firstExactDay());
        assertEquals("Z", read.zone);
        Properties info = new Properties();
        try (InputStream in = Files.newInputStream(root.resolve("info.properties"))) {
            info.load(in);
        }
        LocalDateTime lastUpdate = LocalDateTime.parse(info.getProperty("lastUpdate"),
                DateTimeFormatter.ofPattern("dd.MM.yyyy HH:mm:ss"));
        assertFalse(lastUpdate.isBefore(LocalDateTime.ofInstant(before, ZONE)), "without a flush, the time of the write");
    }

    @Test
    void theClaimOfAWalkAndTheZoneAreReadBack() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        StoredStatistics stored = sample();
        stored.walkClaimed = Instant.parse("2026-01-02T03:00:00Z");

        files.write(stored, Set.of(2026), TODAY);

        StoredStatistics read = files.read(ZONE);
        assertEquals(stored.walkClaimed, read.walkClaimed);
        assertEquals("Z", read.zone);
        assertEquals("Z", stored.zone);
        assertEquals(17, stored.infoFiles);
        assertEquals(1250, stored.infoBytes);
        assertEquals(5, stored.generation);
    }

    @Test
    void aZoneIsReadTrimmedAndNoZoneIsNull() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        writeProperties("created=2026-01-02T00\\:00\\:00Z\nzone=Europe/Berlin \n");
        assertEquals("Europe/Berlin", files.read(ZONE).zone);

        writeProperties("created=2026-01-02T00\\:00\\:00Z\n");
        StoredStatistics read = files.read(ZONE);
        assertNull(read.zone);
        assertFalse(read.damaged, "statistics of a version that recorded no zone");
    }

    @Test
    void withoutACreationTimeTheStatisticsAreDamagedAndBeginNow() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        writeProperties("generation=3\n");
        Instant before = Instant.now();

        StoredStatistics read = files.read(ZONE);

        assertTrue(read.damaged);
        assertFalse(read.history.created().isBefore(before));
        assertEquals(3, read.generation);
        assertTrue(read.history.days().isEmpty());
    }

    @Test
    void aMissingKeyDoesNotHideAnEarlierDamage() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        writeProperties("created=yesterday\n");

        assertTrue(files.read(ZONE).damaged, "trackingSince and the rest are missing after it");
    }

    @Test
    void numbersThatAreNotNumbersAreDamaged() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        writeProperties("created=2026-01-02T00\\:00\\:00Z\ngeneration= 7 \nopeningFiles=many\n");

        StoredStatistics read = files.read(ZONE);

        assertTrue(read.damaged);
        assertEquals(7, read.generation);
        assertEquals(0, read.history.openingFiles());
        assertEquals(7, files.generation());
    }

    /**
     * A file that can't be loaded is read as empty: nothing of what came before the malformed line is trusted.
     */
    @Test
    void aMalformedPropertiesFileIsReadAsEmpty() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        writeProperties("created=2020-01-01T00\\:00\\:00Z\ngeneration=5\nbad=\\uZZZZ\n");
        Instant before = Instant.now();

        StoredStatistics read = files.read(ZONE);

        assertTrue(read.damaged);
        assertEquals(0, read.generation);
        assertFalse(read.history.created().isBefore(before));
    }

    @Test
    void blankLinesARowWithoutTheHeaderAndOtherCsvFilesAreRead() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        files.write(sample(), Set.of(2025, 2026), TODAY);
        Path csv = statistics().resolve("2026.csv");
        List<String> rows = Files.readAllLines(csv);
        rows.remove(0); // the header
        rows.add(1, "  ");
        rows.add("");
        Files.write(csv, rows);
        Files.writeString(statistics().resolve("notes.csv"), "not a year;of the statistics\n");
        Files.writeString(statistics().resolve("20260.csv"), "not a year;of the statistics\n");

        StoredStatistics read = files.read(ZONE);

        assertFalse(read.damaged);
        assertEquals(sample().history.days(), read.history.days());
    }

    @Test
    void aRowWithAColumnMissingIsDamaged() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        files.write(sample(), Set.of(2025, 2026), TODAY);
        Path csv = statistics().resolve("2026.csv");
        List<String> rows = Files.readAllLines(csv);
        rows.set(1, rows.get(1).substring(0, rows.get(1).lastIndexOf(';')));
        Files.write(csv, rows);

        StoredStatistics read = files.read(ZONE);

        assertTrue(read.damaged);
        assertFalse(read.history.days().containsKey(LocalDate.of(2026, 1, 1)));
    }

    @Test
    void aYearFileThatIsNotUtf8IsDamaged() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);
        files.write(sample(), Set.of(2025), TODAY);
        Files.write(statistics().resolve("2026.csv"), new byte[]{'2', '0', (byte) 0xFF, (byte) 0xFE, '\n'});

        StoredStatistics read = files.read(ZONE);

        assertTrue(read.damaged);
        assertTrue(read.history.days().containsKey(LocalDate.of(2025, 12, 30)), "the other years are read");
    }

    @Test
    void theYearsAfterTheGivenOneAreDeleted() throws IOException {
        Path directory = Files.createDirectories(statistics());
        for (String name : new String[]{"2025.csv", "2026.csv", "2027.csv", "2030.csv", "notes.csv", "2027.txt"}) {
            Files.writeString(directory.resolve(name), "x");
        }

        new StatisticsFiles(root).deleteYearsAfter(2026);

        assertTrue(Files.exists(directory.resolve("2025.csv")));
        assertTrue(Files.exists(directory.resolve("2026.csv")));
        assertFalse(Files.exists(directory.resolve("2027.csv")));
        assertFalse(Files.exists(directory.resolve("2030.csv")));
        assertTrue(Files.exists(directory.resolve("notes.csv")));
        assertTrue(Files.exists(directory.resolve("2027.txt")));
    }

    @Test
    void withoutTheDirectoryNothingIsDeletedOrCreated() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);

        files.deleteTemporaryFiles();
        files.deleteYearsAfter(2026);

        assertFalse(Files.exists(statistics()));
    }

    @Test
    void infoPropertiesThatDoNotHoldBothTotalsAreNotUnderstood() throws IOException {
        StatisticsFiles files = new StatisticsFiles(root);

        Files.writeString(root.resolve("info.properties"), "size=3\n");
        assertNull(files.readInfoProperties());
        Files.writeString(root.resolve("info.properties"), "size=3\ntotalsize=many\n");
        assertNull(files.readInfoProperties());
        Files.writeString(root.resolve("info.properties"), "size= 3 \ntotalsize= 30\n");
        assertArrayEquals(new long[]{3, 30}, files.readInfoProperties());
    }
}
