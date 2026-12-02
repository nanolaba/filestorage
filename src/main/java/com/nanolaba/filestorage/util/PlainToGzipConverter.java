package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.gzip.GzipCompressingInputStream;
import com.nanolaba.filestorage.plain.StorageLayout;

import java.io.File;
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
 * while it is converted is kept, and the conversion stops with an error.
 */
public class PlainToGzipConverter {

    private int bufferSize = 64 * 1024;
    private int compressionLevel = Deflater.DEFAULT_COMPRESSION;
    private boolean skipIncompressible = true;

    private String rootFolder;
    private String sourceFileExtension = "dt";
    private String destFileExtension = "gz";

    public String getRootFolder() {
        return rootFolder;
    }

    public void setRootFolder(String rootFolder) {
        this.rootFolder = rootFolder;
    }

    public String getSourceFileExtension() {
        return sourceFileExtension;
    }

    public void setSourceFileExtension(String sourceFileExtension) {
        this.sourceFileExtension = sourceFileExtension;
    }

    public String getDestFileExtension() {
        return destFileExtension;
    }

    public void setDestFileExtension(String destFileExtension) {
        this.destFileExtension = destFileExtension;
    }

    /**
     * @deprecated misspelt: use {@link #getSourceFileExtension()}
     */
    @Deprecated
    public String getSourceFileExtention() {
        return getSourceFileExtension();
    }

    /**
     * @deprecated misspelt: use {@link #setSourceFileExtension(String)}
     */
    @Deprecated
    public void setSourceFileExtention(String sourceFileExtension) {
        setSourceFileExtension(sourceFileExtension);
    }

    /**
     * @deprecated misspelt: use {@link #getDestFileExtension()}
     */
    @Deprecated
    public String getDestFileExtention() {
        return getDestFileExtension();
    }

    /**
     * @deprecated misspelt: use {@link #setDestFileExtension(String)}
     */
    @Deprecated
    public void setDestFileExtention(String destFileExtension) {
        setDestFileExtension(destFileExtension);
    }

    public int getCompressionLevel() {
        return compressionLevel;
    }

    /**
     * See {@link com.nanolaba.filestorage.gzip.GzipProxyStorage#setCompressionLevel(int)}.
     */
    public void setCompressionLevel(int compressionLevel) {
        this.compressionLevel = compressionLevel;
    }

    public boolean isSkipIncompressible() {
        return skipIncompressible;
    }

    /**
     * See {@link com.nanolaba.filestorage.gzip.GzipProxyStorage#setSkipIncompressible(boolean)}.
     */
    public void setSkipIncompressible(boolean skipIncompressible) {
        this.skipIncompressible = skipIncompressible;
    }

    public void startConversion() throws IOException {
        convertFolder(new File(rootFolder));
        changeLayout(Paths.get(rootFolder));
    }

    /**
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
                out.getFD().sync();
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
     * Tries for about 10 seconds: an antivirus or an indexer may hold a file that has just been read.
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
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    protected File createNewFile(File file) {
        String fileName = file.getAbsolutePath();
        return new File(fileName.substring(0, fileName.length() - sourceFileExtension.length()) + destFileExtension);
    }
}
