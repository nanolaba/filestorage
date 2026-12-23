package com.nanolaba.filestorage.plain;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * How a {@link FileStorage} names its files: the extension of the data files and the number of digits in a
 * directory name. It is the format of the storage on disk, so it is kept in {@code <root>/storage.properties} and a
 * {@code FileStorage} set up differently refuses the directory instead of finding it empty and writing its files
 * next to the others. Versions before 0.3.0 neither read nor write this file.
 */
public final class StorageLayout {

    /** The name of the file in the root that keeps the layout. */
    public static final String FILENAME = "storage.properties";
    /** The key of the extension of the data files in {@link #FILENAME}. */
    public static final String DATAFILE_EXTENSION = "datafileExtension";
    /** The key of the number of digits in a directory name in {@link #FILENAME}. */
    public static final String MAX_SUBDIR_NAME_LENGTH = "maxSubdirNameLength";

    /**
     * A data file, a temporary file of a save or of the converter: an id and what follows its first dot.
     */
    private static final Pattern ID_FILE = Pattern.compile("(-?\\d+)\\.(.+)");
    private static final Pattern ID_DIRECTORY = Pattern.compile("-?\\d+");
    private static final String TEMP_SUFFIX = ".tmp";

    private static final AtomicLong TEMP_NAMES = new AtomicLong(System.nanoTime());

    private final String datafileExtension;
    private final int maxSubdirNameLength;

    /**
     * A layout, as {@link FileStorage#setDatafileExtension} and {@link FileStorage#setMaxSubdirNameLength} set it.
     *
     * @param datafileExtension   the extension of the data files, without the dot
     * @param maxSubdirNameLength the number of digits in a directory name
     * @throws NullPointerException if {@code datafileExtension} is {@code null}
     */
    public StorageLayout(String datafileExtension, int maxSubdirNameLength) {
        this.datafileExtension = Objects.requireNonNull(datafileExtension, "datafileExtension");
        this.maxSubdirNameLength = maxSubdirNameLength;
    }

    /**
     * The extension of the data files.
     *
     * @return the extension without the dot
     */
    public String getDatafileExtension() {
        return datafileExtension;
    }

    /**
     * The number of digits in a directory name.
     *
     * @return the number of digits
     */
    public int getMaxSubdirNameLength() {
        return maxSubdirNameLength;
    }

    /**
     * The layout kept in the root, or {@code null} if it has none: a new storage or one written before 0.3.0.
     *
     * @param root the root directory of the storage
     * @return the layout of {@link #FILENAME}, or {@code null} if the root has no such file
     * @throws IOException if the file can't be read, lacks a key or holds a length that is not a number
     */
    public static StorageLayout read(Path root) throws IOException {
        Properties properties = load(root);
        if (properties == null) {
            return null;
        }
        String extension = properties.getProperty(DATAFILE_EXTENSION);
        String length = properties.getProperty(MAX_SUBDIR_NAME_LENGTH);
        if (extension == null || length == null) {
            throw new IOException(root.resolve(FILENAME) + " has no " + DATAFILE_EXTENSION + " or "
                    + MAX_SUBDIR_NAME_LENGTH);
        }
        try {
            return new StorageLayout(extension.trim(), Integer.parseInt(length.trim()));
        } catch (NumberFormatException e) {
            throw new IOException(root.resolve(FILENAME) + " has a damaged " + MAX_SUBDIR_NAME_LENGTH, e);
        }
    }

    /**
     * Keeps the layout in the root; the file appears whole or not at all.
     *
     * @param root the root directory of the storage, which must exist
     * @throws IOException if the file can't be written
     */
    public void write(Path root) throws IOException {
        Properties properties = new Properties();
        properties.setProperty(DATAFILE_EXTENSION, datafileExtension);
        properties.setProperty(MAX_SUBDIR_NAME_LENGTH, String.valueOf(maxSubdirNameLength));
        store(root, properties);
    }

    /**
     * What {@link #FILENAME} of a root holds, whichever storage wrote it, or {@code null} if there is no such file.
     */
    static Properties load(Path root) throws IOException {
        Properties properties = new Properties();
        try (InputStream in = Files.newInputStream(root.resolve(FILENAME))) {
            properties.load(in);
        } catch (NoSuchFileException e) {
            return null;
        }
        return properties;
    }

    /**
     * Writes {@link #FILENAME} of a root, whole or not at all.
     */
    static void store(Path root, Properties properties) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        properties.store(bytes, "The layout of the files of this storage: change it only with the files");

        Path target = root.resolve(FILENAME);
        Path temp = root.resolve(FILENAME + "." + Long.toString(TEMP_NAMES.incrementAndGet(), 36) + TEMP_SUFFIX);
        try {
            Files.write(temp, bytes.toByteArray());
            AtomicMove.replace(temp, target);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    /**
     * How the files of a storage written before the layout was kept differ from this layout, or {@code null} if
     * they don't. Walks down one branch of the tree to the first data files, so it reads a few directories, not the
     * whole storage.
     */
    String differenceFromFiles(Path root) throws IOException {
        Path directory = root;
        while (directory != null) {
            List<Path> files = new ArrayList<>();
            TreeSet<Path> subdirectories = new TreeSet<>();
            try (DirectoryStream<Path> entries = Files.newDirectoryStream(directory)) {
                for (Path entry : entries) {
                    String name = entry.getFileName().toString();
                    if (Files.isDirectory(entry)) {
                        if (ID_DIRECTORY.matcher(name).matches()) {
                            if (name.length() != maxSubdirNameLength) {
                                return "directories of " + name.length() + " digits, like " + root.relativize(entry);
                            }
                            subdirectories.add(entry);
                        }
                    } else if (!name.endsWith(TEMP_SUFFIX)) {
                        files.add(entry);
                    }
                }
            }
            String otherFile = null;
            for (Path file : files) {
                Matcher matcher = ID_FILE.matcher(file.getFileName().toString());
                if (matcher.matches()) {
                    if (matcher.group(2).equals(datafileExtension)) {
                        return null;
                    }
                    otherFile = root.relativize(file).toString();
                }
            }
            if (otherFile != null) {
                return "files like " + otherFile;
            }
            directory = subdirectories.pollFirst(); // the smallest, so the branch doesn't depend on the listing
        }
        return null;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof StorageLayout)) {
            return false;
        }
        StorageLayout that = (StorageLayout) o;
        return maxSubdirNameLength == that.maxSubdirNameLength && datafileExtension.equals(that.datafileExtension);
    }

    @Override
    public int hashCode() {
        return Objects.hash(datafileExtension, maxSubdirNameLength);
    }

    @Override
    public String toString() {
        return "files *." + datafileExtension + " in directories of " + maxSubdirNameLength + " digits";
    }
}
