package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StorageException;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Keeps every file as a file on disk.
 * <p>
 * The decimal id is cut into groups of {@link #getMaxSubdirNameLength()} digits: every group but the last is a
 * directory, the last one is the file name. With the defaults the file with id 1234567 is
 * {@code <root>/123/456/7.dt}. This layout is the storage format: storages written by earlier versions are read
 * as they are.
 * <p>
 * A file is written to a temporary file next to it and then renamed over the old version, so a reader never sees a
 * half-written file and a failed save leaves the previous version in place.
 * <p>
 * Configure it with the setters and call {@link #init()} before use.
 */
public class FileStorage implements IStorage {

    private static final String TEMP_SUFFIX = ".tmp";

    /**
     * Unique names for temporary files, cheaper than {@link Files#createTempFile}. Starting from the clock keeps two
     * processes apart; when they meet anyway, the file is created with the next name.
     */
    private static final AtomicLong TEMP_NAMES = new AtomicLong(System.nanoTime());

    private int maxSubdirNameLength = 3;
    private int bufferSize = 64 * 1024;
    private volatile FileStorageInfo storageInfo;

    private String datafileExtension = "dt";

    private String rootDirectory;

    public int getMaxSubdirNameLength() {
        return maxSubdirNameLength;
    }

    public void setMaxSubdirNameLength(int maxSubdirNameLength) {
        this.maxSubdirNameLength = maxSubdirNameLength;
    }

    public int getBufferSize() {
        return bufferSize;
    }

    public void setBufferSize(int bufferSize) {
        this.bufferSize = bufferSize;
    }

    public String getRootDirectory() {
        return rootDirectory;
    }

    public String getDatafileExtension() {
        return datafileExtension;
    }

    public void setDatafileExtension(String datafileExtension) {
        this.datafileExtension = datafileExtension;
    }

    public void setRootDirectory(String rootDirectory) {
        this.rootDirectory = rootDirectory;
    }

    public void setRootDirectoryFile(File rootDirectory) {
        this.rootDirectory = rootDirectory.getAbsolutePath();
    }

    public void init() throws StorageException {
        if (rootDirectory == null) {
            throw new StorageException("The root directory is not set", null);
        }
        storageInfo = createFileStorage();
    }

    protected FileStorageInfo createFileStorage() throws StorageException {
        return new FileStorageInfo(rootDirectory);
    }

    private FileStorageInfo info() {
        FileStorageInfo info = storageInfo;
        if (info == null) {
            throw new IllegalStateException("FileStorage.init() was not called");
        }
        return info;
    }

    @Override
    public void rebuild() throws StorageException {
        FileStorageInfo info = info();
        String suffix = '.' + datafileExtension;
        long[] countAndSize = new long[2];
        try {
            Files.walkFileTree(Paths.get(rootDirectory), new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attributes) {
                    if (attributes.isRegularFile() && file.getFileName().toString().endsWith(suffix)) {
                        countAndSize[0]++;
                        countAndSize[1] += attributes.size();
                    }
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult visitFileFailed(Path file, IOException e) throws IOException {
                    // A file deleted while the tree is walked.
                    if (e instanceof NoSuchFileException) {
                        return FileVisitResult.CONTINUE;
                    }
                    throw e;
                }
            });
        } catch (IOException e) {
            throw new StorageException("Can't count the files in " + rootDirectory, e, null);
        }
        info.reset(countAndSize[0], countAndSize[1]);
    }

    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        Objects.requireNonNull(id, "id");
        FileStorageInfo info = info();
        Path file = path(id);
        Path temp = null;
        try (in) {
            long length;
            OutputStream opened = null;
            while (opened == null) {
                temp = file.resolveSibling(file.getFileName() + "." + Long.toString(TEMP_NAMES.incrementAndGet(), 36)
                        + TEMP_SUFFIX);
                try {
                    opened = Files.newOutputStream(temp, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
                } catch (NoSuchFileException e) {
                    // The first file in this directory: creating the directories every time costs a system call.
                    Files.createDirectories(file.getParent());
                } catch (FileAlreadyExistsException e) {
                    // Another process has taken the name.
                }
            }
            try (OutputStream out = opened) {
                length = copy(in, out);
            }
            long previousLength = sizeOrMinusOne(file);
            AtomicMove.replace(temp, file);
            temp = null;
            if (previousLength < 0) {
                info.update(1L, length);
            } else {
                info.update(0L, length - previousLength);
            }
            return new SaveResult(length);
        } catch (IOException e) {
            throw new StorageException("Can't save file for id '" + id + '\'', e, id);
        } finally {
            if (temp != null) {
                deleteQuietly(temp);
            }
        }
    }

    private long copy(InputStream in, OutputStream out) throws IOException {
        byte[] buffer = new byte[bufferSize];
        long total = 0;
        for (int n; (n = in.read(buffer)) != -1; ) {
            out.write(buffer, 0, n);
            total += n;
        }
        return total;
    }

    private static long sizeOrMinusOne(Path file) throws IOException {
        try {
            return Files.size(file);
        } catch (NoSuchFileException e) {
            return -1L;
        }
    }

    private static void deleteQuietly(Path file) {
        try {
            Files.deleteIfExists(file);
        } catch (IOException ignored) {
            // A temporary file nobody reads: rebuild() and the readers skip it.
        }
    }

    @Override
    public void read(Long id, OutputStream out) throws StorageException {
        try (InputStream in = readAsStream(id)) {
            copy(in, out);
        } catch (IOException e) {
            throw new StorageException("Can't read file for id '" + id + '\'', e, id);
        }
    }

    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        try {
            return Files.newInputStream(path(id));
        } catch (NoSuchFileException e) {
            throw new StorageException("The file for id '" + id + "' does not exist", id);
        } catch (IOException e) {
            throw new StorageException("Can't read file for id '" + id + '\'', e, id);
        }
    }

    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        FileStorageInfo info = info();
        Path file = path(id);
        try {
            long length = sizeOrMinusOne(file);
            if (length >= 0 && Files.deleteIfExists(file)) {
                info.update(-1L, -length);
            }
        } catch (IOException e) {
            throw new StorageException("Can't delete file for id '" + id + '\'', e, id);
        }
    }

    @Override
    public long size(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        try {
            return Math.max(0L, sizeOrMinusOne(path(id)));
        } catch (IOException e) {
            throw new StorageException("Can't read the size of file for id '" + id + '\'', e, id);
        }
    }

    @Override
    public boolean isExists(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        return Files.exists(path(id));
    }

    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        return info();
    }

    private Path path(Long id) {
        return getFileForId(rootDirectory, id).toPath();
    }

    public File getFileForId(String rootDirectory, Long id) {
        String serializedId = serializeId(id);
        StringBuilder path = new StringBuilder(rootDirectory.length() + serializedId.length() * 2 + 8)
                .append(rootDirectory);

        for (int i = 0; i < serializedId.length(); i++) {
            if (i % maxSubdirNameLength == 0) {
                path.append('/');
            }
            path.append(serializedId.charAt(i));
        }

        path.append('.').append(datafileExtension);

        return new File(path.toString()).getAbsoluteFile();
    }

    public String serializeId(Long id) {
        return String.valueOf(id);
    }
}
