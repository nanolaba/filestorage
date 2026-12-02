package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.util.DayChanges;
import com.nanolaba.filestorage.util.DayHistory;
import com.nanolaba.filestorage.util.DayRecord;

import java.io.BufferedReader;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * The files of the statistics of a storage: {@code <root>/statistics/<year>.csv}, {@code statistics.properties} and
 * {@code statistics.lock}, and {@code <root>/info.properties}, which versions before the statistics read. Everything
 * is changed under {@link #locked}, so instances of one process (a lock in memory) and other processes (a file lock)
 * do not write at once. Every file is written whole or not at all (a temporary file and a rename). Reading never
 * throws for the content of a file: what is not understood is skipped and {@link StoredStatistics#damaged} is set.
 */
final class StatisticsFiles {

    static final String DIRECTORY = "statistics";
    static final String PROPERTIES = "statistics.properties";
    static final String LOCK = "statistics.lock";
    static final String INFO = "info.properties";

    static final String HEADER = "date;added_files;added_bytes;removed_files;removed_bytes;files;bytes;volume_total;"
            + "volume_free;exact;kept_files;kept_bytes;gone_files;gone_bytes";

    private static final String SEPARATOR = ";";
    private static final int COLUMNS = 14;
    private static final Pattern YEAR_FILE = Pattern.compile("(\\d{4})\\.csv");
    private static final DateTimeFormatter INFO_DATE = DateTimeFormatter.ofPattern("dd.MM.yyyy HH:mm:ss");
    private static final DayRecord NOTHING = new DayRecord(0, 0, 0, 0, 0, 0, -1, -1);

    private static final ConcurrentMap<Path, ReentrantLock> LOCKS = new ConcurrentHashMap<>();
    private static final AtomicLong TEMP_NAMES = new AtomicLong(System.nanoTime());

    interface Locked<T> {
        T run() throws IOException;
    }

    private final Path root;
    private final Path directory;
    private final ReentrantLock processLock;

    StatisticsFiles(Path root) {
        this.root = root.toAbsolutePath().normalize();
        this.directory = this.root.resolve(DIRECTORY);
        this.processLock = LOCKS.computeIfAbsent(this.root, key -> new ReentrantLock());
    }

    /**
     * Runs the action with the statistics of this root locked against other threads and processes. Reentrant in a
     * thread.
     */
    <T> T locked(Locked<T> action) throws IOException {
        processLock.lock();
        try {
            if (processLock.getHoldCount() > 1) {
                return action.run();
            }
            Files.createDirectories(directory);
            try (FileChannel channel = FileChannel.open(directory.resolve(LOCK),
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                 FileLock ignored = channel.lock()) {
                return action.run();
            }
        } finally {
            processLock.unlock();
        }
    }

    /**
     * What the files hold, or {@code null} if there is no {@code statistics.properties}.
     */
    StoredStatistics read(ZoneId zone) throws IOException {
        Properties properties = new Properties();
        boolean[] damaged = new boolean[1];
        try (InputStream in = Files.newInputStream(directory.resolve(PROPERTIES))) {
            properties.load(in);
        } catch (NoSuchFileException e) {
            return null;
        } catch (IllegalArgumentException e) {
            properties.clear();
            damaged[0] = true;
        }
        StoredStatistics stored = new StoredStatistics();
        Instant created = instant(properties, "created", damaged, true);
        boolean createdKnown = created != null;
        if (!createdKnown) {
            created = Instant.now();
        }
        stored.trackingSince = instant(properties, "trackingSince", damaged, false);
        stored.lastRebuild = instant(properties, "lastRebuild", damaged, false);
        stored.walkClaimed = instant(properties, "walkClaimed", damaged, false);
        stored.lastFlush = instant(properties, "lastFlush", damaged, false);
        stored.generation = number(properties, "generation", damaged);
        stored.infoFiles = number(properties, "infoFiles", damaged);
        stored.infoBytes = number(properties, "infoBytes", damaged);
        String recordedZone = properties.getProperty("zone");
        stored.zone = recordedZone == null ? null : recordedZone.trim();
        LocalDate firstExactDay = stored.trackingSince == null
                ? null : stored.trackingSince.atZone(zone).toLocalDate().plusDays(1);
        stored.history = new DayHistory(created, firstExactDay, zone);
        stored.history.setOpening(number(properties, "openingFiles", damaged),
                number(properties, "openingBytes", damaged));
        readYears(stored.history, damaged);
        if (!createdKnown && !stored.history.days().isEmpty()) {
            // without the creation time the earliest row is the best guess; a later one would drop the rows before it
            stored.history.lowerCreated(stored.history.days().firstKey().atStartOfDay(zone).toInstant());
        }
        stored.damaged = damaged[0];
        return stored;
    }

    /**
     * Writes the files of the given years, then {@code info.properties}, then {@code statistics.properties}, which
     * is the commit: another reader sees the new generation only after the rest is there. The generation, the totals
     * written to {@code info.properties} and the zone are set in {@code stored} too.
     */
    void write(StoredStatistics stored, Set<Integer> years, LocalDate today) throws IOException {
        DayHistory history = stored.history;
        ZoneId zone = history.zone();
        Files.createDirectories(directory);
        for (int year : new TreeSet<>(years)) {
            writeYear(history, year, today);
        }
        long files = history.files(new DayChanges());
        long bytes = history.bytes(new DayChanges());
        Instant stamp = stored.lastFlush != null ? stored.lastFlush : Instant.now();

        Properties info = new Properties();
        info.setProperty("size", String.valueOf(files));
        info.setProperty("totalsize", String.valueOf(bytes));
        info.setProperty("lastUpdate", INFO_DATE.format(LocalDateTime.ofInstant(stamp, zone)));
        replace(root.resolve(INFO), store(info, "Totals of the storage"));

        long generation = stored.generation + 1;
        Properties properties = new Properties();
        properties.setProperty("created", history.created().toString());
        if (stored.trackingSince != null) {
            properties.setProperty("trackingSince", stored.trackingSince.toString());
        }
        if (stored.lastRebuild != null) {
            properties.setProperty("lastRebuild", stored.lastRebuild.toString());
        }
        if (stored.walkClaimed != null) {
            properties.setProperty("walkClaimed", stored.walkClaimed.toString());
        }
        if (stored.lastFlush != null) {
            properties.setProperty("lastFlush", stored.lastFlush.toString());
        }
        properties.setProperty("zone", zone.getId());
        properties.setProperty("generation", String.valueOf(generation));
        properties.setProperty("openingFiles", String.valueOf(history.openingFiles()));
        properties.setProperty("openingBytes", String.valueOf(history.openingBytes()));
        properties.setProperty("infoFiles", String.valueOf(files));
        properties.setProperty("infoBytes", String.valueOf(bytes));
        replace(directory.resolve(PROPERTIES), store(properties, "Statistics of the storage"));
        stored.generation = generation;
        stored.infoFiles = files;
        stored.infoBytes = bytes;
        stored.zone = zone.getId();
    }

    /**
     * The generation of {@code statistics.properties}, or -1 if there is no such file.
     */
    long generation() throws IOException {
        Properties properties = new Properties();
        try (InputStream in = Files.newInputStream(directory.resolve(PROPERTIES))) {
            properties.load(in);
        } catch (NoSuchFileException | IllegalArgumentException e) {
            return -1;
        }
        return number(properties, "generation", new boolean[1]);
    }

    /**
     * {@code {size, totalsize}} of {@code info.properties}, or {@code null} if it is missing or not understood.
     */
    long[] readInfoProperties() throws IOException {
        Properties properties = new Properties();
        try (InputStream in = Files.newInputStream(root.resolve(INFO))) {
            properties.load(in);
        } catch (NoSuchFileException | IllegalArgumentException e) {
            return null;
        }
        try {
            return new long[]{Long.parseLong(properties.getProperty("size").trim()),
                    Long.parseLong(properties.getProperty("totalsize").trim())};
        } catch (NumberFormatException | NullPointerException e) {
            return null;
        }
    }

    /**
     * Deletes the {@code *.tmp} files of the directory. Files are written only under the lock, so the ones that are
     * there when the caller holds it were abandoned.
     */
    void deleteTemporaryFiles() throws IOException {
        if (!Files.isDirectory(directory)) {
            return;
        }
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory, "*.tmp")) {
            for (Path entry : entries) {
                Files.deleteIfExists(entry);
            }
        }
    }

    /**
     * Deletes the files of the years after {@code year}: a clock that ran ahead left them, and nothing rewrites them
     * until the clock reaches that year again.
     */
    void deleteYearsAfter(int year) throws IOException {
        if (!Files.isDirectory(directory)) {
            return;
        }
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory, "*.csv")) {
            for (Path entry : entries) {
                Matcher name = YEAR_FILE.matcher(entry.getFileName().toString());
                if (name.matches() && Integer.parseInt(name.group(1)) > year) {
                    Files.deleteIfExists(entry);
                }
            }
        }
    }

    private void writeYear(DayHistory history, int year, LocalDate today) throws IOException {
        List<DayInfo> days = history.days(LocalDate.of(year, 1, 1), LocalDate.of(year, 12, 31), today,
                new DayChanges());
        StringBuilder text = new StringBuilder(HEADER).append('\n');
        for (DayInfo day : days) {
            DayRecord r = history.days().getOrDefault(day.date(), NOTHING);
            text.append(day.date()).append(SEPARATOR)
                    .append(day.addedFiles()).append(SEPARATOR)
                    .append(day.addedBytes()).append(SEPARATOR)
                    .append(day.removedFiles()).append(SEPARATOR)
                    .append(day.removedBytes()).append(SEPARATOR)
                    .append(day.files()).append(SEPARATOR)
                    .append(day.bytes()).append(SEPARATOR)
                    .append(day.volumeTotal()).append(SEPARATOR)
                    .append(day.volumeFree()).append(SEPARATOR)
                    .append(day.exact()).append(SEPARATOR)
                    .append(r.keptFiles()).append(SEPARATOR)
                    .append(r.keptBytes()).append(SEPARATOR)
                    .append(r.goneFiles()).append(SEPARATOR)
                    .append(r.goneBytes()).append('\n');
        }
        replace(directory.resolve(String.format("%04d.csv", year)), text.toString().getBytes(StandardCharsets.UTF_8));
    }

    private void readYears(DayHistory history, boolean[] damaged) throws IOException {
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory, "*.csv")) {
            for (Path entry : entries) {
                if (YEAR_FILE.matcher(entry.getFileName().toString()).matches()) {
                    files.add(entry);
                }
            }
        }
        for (Path file : files) {
            try (BufferedReader reader = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
                String line;
                boolean first = true;
                while ((line = reader.readLine()) != null) {
                    if (first) {
                        first = false;
                        if (line.startsWith("date" + SEPARATOR)) {
                            continue;
                        }
                    }
                    if (!line.isBlank() && !readRow(history, line)) {
                        damaged[0] = true;
                    }
                }
            } catch (CharacterCodingException e) {
                damaged[0] = true;
            }
        }
    }

    private static boolean readRow(DayHistory history, String line) {
        String[] cells = line.split(SEPARATOR, -1);
        if (cells.length < COLUMNS) {
            return false;
        }
        try {
            LocalDate day = LocalDate.parse(cells[0].trim());
            // the derived columns are not used, but a row where they are not numbers is a damaged row
            for (int column : new int[]{1, 2, 5, 6}) {
                Long.parseLong(cells[column].trim());
            }
            history.put(day, new DayRecord(
                    Long.parseLong(cells[10].trim()), Long.parseLong(cells[11].trim()),
                    Long.parseLong(cells[12].trim()), Long.parseLong(cells[13].trim()),
                    Long.parseLong(cells[3].trim()), Long.parseLong(cells[4].trim()),
                    Long.parseLong(cells[7].trim()), Long.parseLong(cells[8].trim())));
            return true;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static Instant instant(Properties properties, String key, boolean[] damaged, boolean required) {
        String value = properties.getProperty(key);
        if (value == null) {
            damaged[0] |= required;
            return null;
        }
        try {
            return Instant.parse(value.trim());
        } catch (RuntimeException e) {
            damaged[0] = true;
            return null;
        }
    }

    private static long number(Properties properties, String key, boolean[] damaged) {
        String value = properties.getProperty(key);
        if (value == null) {
            return 0;
        }
        try {
            return Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            damaged[0] = true;
            return 0;
        }
    }

    private static byte[] store(Properties properties, String comment) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        properties.store(bytes, comment);
        return bytes.toByteArray();
    }

    private static void replace(Path target, byte[] content) throws IOException {
        Path temp = target.resolveSibling(target.getFileName() + "." + Long.toString(TEMP_NAMES.incrementAndGet(), 36)
                + ".tmp");
        try {
            Files.write(temp, content);
            AtomicMove.replace(temp, target);
        } finally {
            Files.deleteIfExists(temp);
        }
    }
}
