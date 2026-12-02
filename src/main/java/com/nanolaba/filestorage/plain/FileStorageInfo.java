package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StorageException;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The file count and the total size of a {@link FileStorage}, kept in {@code info.properties} in its root.
 * <p>
 * The counts are saved on every change. They are statistics: {@link FileStorage#rebuild()} recounts them from the
 * files, and a damaged file reads as zero counts.
 * They stay exact only while one {@code FileStorageInfo} changes the directory: two processes writing to the same
 * storage overwrite each other's counts.
 */
public class FileStorageInfo implements IStorageInfo {

    public static final String PROPERTY_FILE_COUNT = "size";
    public static final String PROPERTY_TOTAL_SIZE = "totalsize";
    public static final String PROPERTY_LAST_UPDATE = "lastUpdate";

    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern("dd.MM.yyyy HH:mm:ss");

    private final File root;
    private final File propertiesFile;

    private String filename = "info.properties";

    // Guarded by this. The version counts the changes.
    private long fileCount;
    private long totalSize;
    private String lastUpdate;
    private long version;

    // Only the thread that set the flag writes the file.
    private final AtomicBoolean writing = new AtomicBoolean();
    private volatile long savedVersion;

    public FileStorageInfo(String rootDirectory) throws StorageException {
        root = new File(rootDirectory);
        propertiesFile = new File(new File(rootDirectory + '/' + filename).getAbsolutePath());

        try {
            Files.createDirectories(propertiesFile.toPath().getParent());
            Properties properties = new Properties();
            try (InputStream in = Files.newInputStream(propertiesFile.toPath())) {
                properties.load(in);
            } catch (NoSuchFileException e) {
                // A new storage.
            }
            fileCount = parse(properties.getProperty(PROPERTY_FILE_COUNT));
            totalSize = parse(properties.getProperty(PROPERTY_TOTAL_SIZE));
            lastUpdate = properties.getProperty(PROPERTY_LAST_UPDATE);
        } catch (IOException e) {
            throw new StorageException(e, null);
        }
    }

    /**
     * A damaged count is not worth failing the storage for: it is zero until the next rebuild.
     */
    private static long parse(String value) {
        try {
            return value == null ? 0L : Long.parseLong(value.trim());
        } catch (NumberFormatException e) {
            return 0L;
        }
    }

    @Override
    public synchronized long getFileCount() throws StorageException {
        return fileCount;
    }

    @Override
    public synchronized long getTotalSize() throws StorageException {
        return totalSize;
    }

    // A stub until the day history is kept here.
    @Override
    public Instant getCreated() {
        return null;
    }

    @Override
    public Instant getLastRebuild() {
        return null;
    }

    @Override
    public ZoneId getZone() {
        return ZoneId.systemDefault();
    }

    @Override
    public List<DayInfo> getDays(LocalDate from, LocalDate to) {
        return List.of();
    }

    public void increaseStorageSize(long size) throws StorageException {
        update(1L, size);
    }

    public void decreaseStorageSize(long size) throws StorageException {
        update(-1L, -size);
    }

    /**
     * Adds the deltas to the counts and saves them.
     */
    public void update(long fileCountDelta, long totalSizeDelta) throws StorageException {
        synchronized (this) {
            fileCount += fileCountDelta;
            totalSize += totalSizeDelta;
            version++;
        }
        save();
    }

    /**
     * Sets the counts and saves them.
     */
    public void reset(long fileCount, long totalSize) throws StorageException {
        synchronized (this) {
            this.fileCount = fileCount;
            this.totalSize = totalSize;
            version++;
        }
        save();
    }

    /**
     * Sets the counts to zero without saving them.
     */
    public synchronized void clearCount() {
        fileCount = 0L;
        totalSize = 0L;
    }

    private synchronized long version() {
        return version;
    }

    /**
     * Writes the latest counts. One thread writes at a time; the others only change the counts in memory, and the
     * writer writes again when they changed during its write. So concurrent saves don't queue up for the file, and
     * the last change is always written by someone.
     */
    private void save() throws StorageException {
        while (savedVersion != version() && writing.compareAndSet(false, true)) {
            try {
                Properties properties;
                long writtenVersion;
                synchronized (this) {
                    writtenVersion = version;
                    lastUpdate = DATE_FORMAT.format(LocalDateTime.now());
                    properties = getProperties();
                }
                write(properties);
                savedVersion = writtenVersion;
            } finally {
                writing.set(false);
            }
        }
    }

    /**
     * Writes over the file in one write of about a hundred bytes and cuts what is left of the old content. It is a
     * third of the cost of writing a new file and renaming it over the old one, which matters since every save of
     * the storage writes the counts.
     */
    private void write(Properties properties) throws StorageException {
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(128);
            properties.store(bytes, "");
            ByteBuffer buffer = ByteBuffer.wrap(bytes.toByteArray());
            try (FileChannel channel = FileChannel.open(propertiesFile.toPath(),
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE)) {
                while (buffer.hasRemaining()) {
                    channel.write(buffer, buffer.position());
                }
                channel.truncate(buffer.limit());
            }
        } catch (IOException e) {
            throw new StorageException(e, null);
        }
    }

    public File getRoot() {
        return root;
    }

    public File getPropertiesFile() {
        return propertiesFile;
    }

    /**
     * A copy of the counts as they are written to the file.
     */
    public synchronized Properties getProperties() {
        Properties properties = new Properties();
        properties.setProperty(PROPERTY_FILE_COUNT, String.valueOf(fileCount));
        properties.setProperty(PROPERTY_TOTAL_SIZE, String.valueOf(totalSize));
        if (lastUpdate != null) {
            properties.setProperty(PROPERTY_LAST_UPDATE, lastUpdate);
        }
        return properties;
    }

    public String getFilename() {
        return filename;
    }

    /**
     * @deprecated has no effect: the file is chosen in the constructor.
     */
    @Deprecated
    public void setFilename(String filename) {
        this.filename = filename;
    }
}
