package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.gzip.GzipCompressingInputStream;
import com.nanolaba.filestorage.plain.StorageLayout;

import java.io.File;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.zip.Deflater;

/**
 * Turns a plain {@link com.nanolaba.filestorage.plain.FileStorage} into one for
 * {@link com.nanolaba.filestorage.gzip.GzipProxyStorage}: gzips every {@code .dt} file under the root into a
 * {@code .gz} file next to it and deletes the original. Afterwards the root is read by a {@code FileStorage} with the
 * data file extension {@code gz}, wrapped in a {@code GzipProxyStorage}; call its {@code rebuild()} to count the new
 * files. Each {@code .gz} file keeps the modification time of its {@code .dt} file, which the statistics of a storage
 * date the file by. After conversion and {@code rebuild()} the files lying in every day are counted in compressed
 * bytes, while the {@code gone}/{@code removed} counts of past days stay in uncompressed bytes.
 * <p>
 * Each {@code .gz} file appears whole or not at all, and the original is deleted only after it: a conversion that
 * stopped half way is finished by running it again. Run it while nothing writes to the storage: a file saved again
 * while it is converted is kept, and the conversion stops with an error. To move the files while the application
 * works, use a {@link com.nanolaba.filestorage.fallback.FallbackStorage}.
 */
public class PlainToGzipConverter {

    private int bufferSize = 64 * 1024;
    private int compressionLevel = Deflater.DEFAULT_COMPRESSION;
    private boolean skipIncompressible = true;

    private String rootFolder;
    private String sourceFileExtension = "dt";
    private String destFileExtension = "gz";

    /**
     * Forces a converted file to the disk; a test sees it called.
     */
    interface Sync {
        void sync(FileDescriptor file) throws IOException;
    }

    /**
     * Waits before the next attempt to delete a file; a test waits for nothing.
     */
    interface Pause {
        void pause(long millis) throws InterruptedException;
    }

    Sync sync = FileDescriptor::sync;
    Pause pause = Thread::sleep;

    /**
     * A converter with the defaults, from {@code .dt} to {@code .gz}: set the {@link #setRootFolder root folder},
     * then call {@link #startConversion()}.
     */
    public PlainToGzipConverter() {
    }

    /**
     * The root directory of the storage to convert.
     *
     * @return the directory, see {@link #setRootFolder}
     */
    public String getRootFolder() {
        return rootFolder;
    }

    /**
     * The root directory of the storage to convert, as the {@link com.nanolaba.filestorage.plain.FileStorage} has
     * it; required.
     *
     * @param rootFolder the path of the directory
     */
    public void setRootFolder(String rootFolder) {
        this.rootFolder = rootFolder;
    }

    /**
     * The extension of the files to convert.
     *
     * @return the extension without the dot, see {@link #setSourceFileExtension}
     */
    public String getSourceFileExtension() {
        return sourceFileExtension;
    }

    /**
     * The extension of the files to convert, without the dot; {@code dt} by default.
     *
     * @param sourceFileExtension the extension without the dot
     */
    public void setSourceFileExtension(String sourceFileExtension) {
        this.sourceFileExtension = sourceFileExtension;
    }

    /**
     * The extension of the converted files.
     *
     * @return the extension without the dot, see {@link #setDestFileExtension}
     */
    public String getDestFileExtension() {
        return destFileExtension;
    }

    /**
     * The extension of the converted files, without the dot; {@code gz} by default.
     *
     * @param destFileExtension the extension without the dot
     */
    public void setDestFileExtension(String destFileExtension) {
        this.destFileExtension = destFileExtension;
    }

    /**
     * The extension of the files to convert.
     *
     * @return the extension without the dot
     * @deprecated misspelt: use {@link #getSourceFileExtension()}
     */
    @Deprecated
    public String getSourceFileExtention() {
        return getSourceFileExtension();
    }

    /**
     * The extension of the files to convert.
     *
     * @param sourceFileExtension the extension without the dot
     * @deprecated misspelt: use {@link #setSourceFileExtension(String)}
     */
    @Deprecated
    public void setSourceFileExtention(String sourceFileExtension) {
        setSourceFileExtension(sourceFileExtension);
    }

    /**
     * The extension of the converted files.
     *
     * @return the extension without the dot
     * @deprecated misspelt: use {@link #getDestFileExtension()}
     */
    @Deprecated
    public String getDestFileExtention() {
        return getDestFileExtension();
    }

    /**
     * The extension of the converted files.
     *
     * @param destFileExtension the extension without the dot
     * @deprecated misspelt: use {@link #setDestFileExtension(String)}
     */
    @Deprecated
    public void setDestFileExtention(String destFileExtension) {
        setDestFileExtension(destFileExtension);
    }

    /**
     * The compression level of the converted files.
     *
     * @return the level, see {@link #setCompressionLevel}
     */
    public int getCompressionLevel() {
        return compressionLevel;
    }

    /**
     * The compression level of the converted files; {@link Deflater#DEFAULT_COMPRESSION} by default. See
     * {@link com.nanolaba.filestorage.gzip.GzipProxyStorage#setCompressionLevel(int)}.
     *
     * @param compressionLevel from 0 to 9, or -1 for the default; another value fails the conversion of the first
     *                         file with an {@link IllegalArgumentException}
     */
    public void setCompressionLevel(int compressionLevel) {
        this.compressionLevel = compressionLevel;
    }

    /**
     * Whether a file whose first buffer does not compress is stored without compressing.
     *
     * @return {@code true} if it is, see {@link #setSkipIncompressible}
     */
    public boolean isSkipIncompressible() {
        return skipIncompressible;
    }

    /**
     * Whether a file whose first buffer does not compress is stored without compressing; on by default. See
     * {@link com.nanolaba.filestorage.gzip.GzipProxyStorage#setSkipIncompressible(boolean)}.
     *
     * @param skipIncompressible {@code true} to store an incompressible file without compressing it
     */
    public void setSkipIncompressible(boolean skipIncompressible) {
        this.skipIncompressible = skipIncompressible;
    }

    /**
     * Converts every file with the source extension under the root folder, in every subdirectory, then switches
     * the data file extension kept in {@link StorageLayout#FILENAME} to the destination one, if the root has that
     * file. A root that doesn't exist has nothing to convert: the method returns without an error.
     *
     * @throws IOException if a file can't be converted or deleted, or changed while it was converted; the files
     *                     converted so far stay converted, the others stay as they were, and running it again goes on
     * @throws NullPointerException if the root folder is not set
     */
    public void startConversion() throws IOException {
        convertFolder(new File(rootFolder));
        changeLayout(Paths.get(rootFolder));
    }

    /**
     * Converts every file under the root folder, as {@link #startConversion()} does.
     *
     * @throws IOException if a file can't be converted, see {@link #startConversion()}
     * @deprecated misspelt: use {@link #startConversion()}
     */
    @Deprecated
    public void startConvertion() throws IOException {
        startConversion();
    }

    /**
     * Once every file is converted, the storage keeps the new extension, so a {@code FileStorage} with it accepts
     * the directory and one with the old extension refuses it. A storage without a kept layout is checked against
     * its files, which are converted by now.
     */
    private void changeLayout(Path root) throws IOException {
        StorageLayout layout = StorageLayout.read(root);
        if (layout != null && layout.getDatafileExtension().equals(sourceFileExtension)) {
            new StorageLayout(destFileExtension, layout.getMaxSubdirNameLength()).write(root);
        }
    }

    /**
     * Converts the files with the source extension in a folder and in all its subfolders.
     *
     * @param folder the folder; nothing is done if it is not a directory
     * @throws IOException if a file can't be converted, see {@link #convertFile}
     */
    protected void convertFolder(File folder) throws IOException {
        File[] files = folder.listFiles();
        if (files != null) {
            for (File file : files) {
                if (file.isDirectory()) {
                    convertFolder(file);
                } else if (file.getName().endsWith('.' + sourceFileExtension)) {
                    convertFile(file);
                }
            }
        }
    }

    /**
     * Converts one file: writes its gzip to a temporary file next to it, forces it to the disk, gives it the
     * modification time of the original, renames it over the {@link #createNewFile target} and deletes the original.
     *
     * @param file a file with the source extension
     * @throws IOException if the file can't be read or the target written, the original changed while it was
     *                     converted, or it can't be deleted; the original stays then
     */
    protected void convertFile(File file) throws IOException {
        BasicFileAttributes before = Files.readAttributes(file.toPath(), BasicFileAttributes.class);
        Path target = createNewFile(file).toPath();
        Path temp = target.resolveSibling(target.getFileName() + ".tmp");
        try {
            try (InputStream source = Files.newInputStream(file.toPath());
                 InputStream in = new GzipCompressingInputStream(source, compressionLevel, bufferSize,
                         skipIncompressible);
                 FileOutputStream out = new FileOutputStream(temp.toFile())) {
                in.transferTo(out);
                // On the disk before the original is deleted: after a power loss the original may be the only copy.
                sync.sync(out.getFD());
            }
            // After the stream is closed, which would otherwise reset it; the rename keeps it.
            Files.setLastModifiedTime(temp, before.lastModifiedTime());
            Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
        BasicFileAttributes after = Files.readAttributes(file.toPath(), BasicFileAttributes.class);
        if (after.size() != before.size() || !after.lastModifiedTime().equals(before.lastModifiedTime())) {
            // Saved again meanwhile: deleting it would lose the new version, which a rerun converts.
            throw new IOException(file + " changed while it was converted; run the conversion again when nothing"
                    + " writes to the storage");
        }
        if (!deleteOldFile(file)) {
            throw new IOException("Can't delete " + file + " after converting it to " + target);
        }
    }

    /**
     * Deletes the original of a converted file. Tries for about 10 seconds: an antivirus or an indexer may hold a
     * file that has just been read.
     *
     * @param file the original file
     * @return {@code true} if the file is gone, {@code false} if it is still there after the last try or the thread
     *         was interrupted
     * @throws IOException not thrown here; declared for a subclass
     */
    protected boolean deleteOldFile(File file) throws IOException {
        for (int attempt = 1; ; attempt++) {
            if (file.delete() || !file.exists()) {
                return true;
            }
            if (attempt >= 1000) {
                return false;
            }
            try {
                pause.pause(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    /**
     * The converted file of an original: its absolute path with the destination extension in place of the source
     * one. Creates nothing.
     *
     * @param file the original file
     * @return the target file
     */
    protected File createNewFile(File file) {
        String fileName = file.getAbsolutePath();
        return new File(fileName.substring(0, fileName.length() - sourceFileExtension.length()) + destFileExtension);
    }
}
