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
import java.util.zip.Deflater;

/**
 * Turns a plain {@link com.nanolaba.filestorage.plain.FileStorage} into one for
 * {@link com.nanolaba.filestorage.gzip.GzipProxyStorage}: gzips every {@code .dt} file under the root into a
 * {@code .gz} file next to it and deletes the original. Afterwards the root is read by a {@code FileStorage} with the
 * data file extension {@code gz}, wrapped in a {@code GzipProxyStorage}; call its {@code rebuild()} to count the new
 * files.
 * <p>
 * Each {@code .gz} file appears whole or not at all, and the original is deleted only after it: a conversion that
 * stopped half way is finished by running it again.
 */
public class PlainToGzipConverter {

    private int bufferSize = 64 * 1024;
    private int compressionLevel = Deflater.DEFAULT_COMPRESSION;
    private boolean skipIncompressible = true;

    private String rootFolder;
    private String sourceFileExtention = "dt";
    private String destFileExtention = "gz";

    public String getRootFolder() {
        return rootFolder;
    }

    public void setRootFolder(String rootFolder) {
        this.rootFolder = rootFolder;
    }

    public String getSourceFileExtention() {
        return sourceFileExtention;
    }

    public void setSourceFileExtention(String sourceFileExtention) {
        this.sourceFileExtention = sourceFileExtention;
    }

    public String getDestFileExtention() {
        return destFileExtention;
    }

    public void setDestFileExtention(String destFileExtention) {
        this.destFileExtention = destFileExtention;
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

    public void startConvertion() throws IOException {
        convertFolder(new File(rootFolder));
        changeLayout(Paths.get(rootFolder));
    }

    /**
     * Once every file is converted, the storage keeps the new extension, so a {@code FileStorage} with it accepts
     * the directory and one with the old extension refuses it. A storage without a kept layout is checked against
     * its files, which are converted by now.
     */
    private void changeLayout(Path root) throws IOException {
        StorageLayout layout = StorageLayout.read(root);
        if (layout != null && layout.getDatafileExtension().equals(sourceFileExtention)) {
            new StorageLayout(destFileExtention, layout.getMaxSubdirNameLength()).write(root);
        }
    }

    protected void convertFolder(File folder) throws IOException {
        File[] files = folder.listFiles();
        if (files != null) {
            for (File file : files) {
                if (file.isDirectory()) {
                    convertFolder(file);
                } else if (file.getName().endsWith('.' + sourceFileExtention)) {
                    convertFile(file);
                }
            }
        }
    }

    protected void convertFile(File file) throws IOException {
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
            Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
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
        return new File(fileName.substring(0, fileName.length() - sourceFileExtention.length()) + destFileExtention);
    }
}
