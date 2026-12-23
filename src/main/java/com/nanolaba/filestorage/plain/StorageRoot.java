package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageException;
import com.nanolaba.logging.LOG;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.regex.Pattern;

/**
 * The root directory of a storage that keeps its format in {@link StorageLayout#FILENAME}, as its {@code init()} finds
 * it.
 */
final class StorageRoot {

    private static final Pattern FILE_OF_A_STORAGE = Pattern.compile("-?\\d+(\\..*)?");

    private StorageRoot() {
    }

    /**
     * The root directory, created if it is missing and that is allowed.
     */
    static Path open(String rootDirectory, boolean create) throws StorageException {
        if (rootDirectory == null) {
            throw new StorageException("The root directory is not set", null);
        }
        Path root = Paths.get(rootDirectory).toAbsolutePath();
        if (!Files.isDirectory(root)) {
            if (!create) {
                throw new StorageException("The root directory of the storage does not exist: " + root, null);
            }
            LOG.info("Creating a new storage in {}", root);
            try {
                Files.createDirectories(root);
            } catch (IOException e) {
                throw new StorageException("Can't create the root directory of the storage " + root, e, null);
            }
        }
        return root;
    }

    /**
     * The format kept in the root, or {@code null} if it is new.
     *
     * @throws StorageException if the root has none but holds files of another storage
     */
    static Properties format(Path root) throws IOException, StorageException {
        // Listed before the format is read: a process that opens the same new root keeps the format first, then saves.
        String file = fileOfAStorage(root);
        Properties kept = StorageLayout.load(root);
        if (kept == null && file != null) {
            throw new StorageException("The directory " + root + " holds files of another storage, like " + file
                    + ", and no " + StorageLayout.FILENAME, null);
        }
        return kept;
    }

    /**
     * The name of a data file or of a directory of digits in the root, or {@code null} if it has none.
     */
    private static String fileOfAStorage(Path root) throws IOException {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(root)) {
            for (Path entry : entries) {
                String name = entry.getFileName().toString();
                if (FILE_OF_A_STORAGE.matcher(name).matches()) {
                    return name;
                }
            }
        }
        return null;
    }
}
