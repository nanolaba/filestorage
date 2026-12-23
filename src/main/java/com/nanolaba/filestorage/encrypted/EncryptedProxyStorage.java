package com.nanolaba.filestorage.encrypted;

import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.FileByFile;
import com.nanolaba.filestorage.util.HashingOutputStream;
import com.nanolaba.filestorage.util.IdLocks;
import com.nanolaba.filestorage.util.Sha256;

import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.security.DigestInputStream;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Keeps the files encrypted in another storage, the {@link #setOriginalStorage original storage}, with AES-256-GCM:
 * whoever gets a disk, a backup or a network share without the {@link #setKey key} can't read them, and a file that was
 * changed there is not read as if it were good.
 * <p>
 * Every file has a key of its own, derived from the main key and a random salt, and is encrypted in chunks of 64 KB, so
 * a file of any size is read and written as a stream. A chunk is given to the reader only after it was checked. A file
 * that was changed, cut off or renamed to another id throws {@link StorageFileDamagedException}; if the first chunk is
 * good, the stream of {@link #readAsStream} throws an {@link IOException} at the damaged one, so <b>what was read before
 * the end of the stream is only the beginning of the file</b>.
 * <p>
 * It doesn't hide the ids, the number of the files, their sizes and times, and it can't tell that an older version of a
 * file was put back under the same id. A lost key means lost files.
 * <p>
 * Compress first: a {@link com.nanolaba.filestorage.gzip.GzipProxyStorage} has this storage as its original storage,
 * since encrypted data doesn't compress. {@link #getStorageInfo()} is the one of the original storage, so its total size
 * is that of the encrypted files, 64 bytes more for a small one.
 * <p>
 * Set the original storage and the key and call {@link #init()}; the other methods throw {@link IllegalStateException}
 * before that.
 */
public class EncryptedProxyStorage implements IStorage {

    /**
     * A change of a file and its {@link #reencrypt() re-encryption} are one step for an id.
     */
    private final IdLocks locks = new IdLocks();
    private final SecureRandom random = new SecureRandom();

    private IStorage originalStorage;
    private EncryptionKey key;
    private List<EncryptionKey> previousKeys = List.of();
    private volatile Opened opened;

    /**
     * The settings as {@link #init()} checked them.
     */
    private record Opened(IStorage original, EncryptionKey key, Map<String, EncryptionKey> keysById) {
    }

    /**
     * A storage without settings: set the {@link #setOriginalStorage original storage} and the {@link #setKey key},
     * then call {@link #init()}.
     */
    public EncryptedProxyStorage() {
    }

    /**
     * The storage that keeps the encrypted files.
     *
     * @return the original storage, see {@link #setOriginalStorage}
     */
    public IStorage getOriginalStorage() {
        return originalStorage;
    }

    /**
     * The storage that keeps the encrypted files; required. This storage neither initializes nor closes it.
     *
     * @param originalStorage the storage of the encrypted files
     */
    public void setOriginalStorage(IStorage originalStorage) {
        this.originalStorage = originalStorage;
    }

    /**
     * The key that encrypts every saved file; required. Not a password: 32 random bytes, which {@code openssl rand
     * -base64 32} makes. Keep it apart from the files and their backups, and keep a copy: without it the files can't be
     * read.
     *
     * @param key 32 bytes in Base64; spaces and line breaks around it are ignored
     * @throws IllegalArgumentException if it is anything else; the message doesn't show it
     */
    public void setKey(String key) {
        this.key = EncryptionKey.parse(key);
    }

    /**
     * The keys that encrypted files until now: they are still read with them, and {@link #reencrypt()} changes them to
     * the current key. None by default. A file names its key by an id derived from it, so their order doesn't matter.
     *
     * @param previousKeys the keys, each as in {@link #setKey}
     * @throws IllegalArgumentException if one of them is not a key
     */
    public void setPreviousKeys(List<String> previousKeys) {
        List<EncryptionKey> keys = new ArrayList<>();
        for (String previousKey : previousKeys) {
            keys.add(EncryptionKey.parse(previousKey));
        }
        this.previousKeys = keys;
    }

    /**
     * Checks the settings and takes them over; call it once they are set. It doesn't initialize the original storage.
     *
     * @throws IllegalStateException if the original storage or the key is not set
     */
    public void init() {
        if (originalStorage == null) {
            throw new IllegalStateException("The original storage is not set");
        }
        if (key == null) {
            throw new IllegalStateException("The key is not set");
        }
        Map<String, EncryptionKey> keysById = new HashMap<>();
        previousKeys.forEach(previous -> keysById.put(previous.id(), previous));
        keysById.put(key.id(), key);
        opened = new Opened(originalStorage, key, keysById);
    }

    private Opened opened() {
        Opened current = opened;
        if (current == null) {
            throw new IllegalStateException("EncryptedProxyStorage.init() was not called");
        }
        return current;
    }

    /**
     * The settings for a save, or the reason why there can't be one, which closes the input as every failed save does.
     */
    private Opened openedFor(Long id, InputStream in) {
        try {
            Objects.requireNonNull(id, "id");
            return opened();
        } catch (RuntimeException e) {
            closeQuietly(in, e);
            throw e;
        }
    }

    /**
     * Encrypts again, with the current {@link #setKey key}, the files that a {@link #setPreviousKeys previous key}
     * encrypted, while the application works; the others are left as they are. When it returns normally, the previous
     * keys are not needed any more, except for the backups made before.
     * <p>
     * A file that fails stays as it is and is logged, and the others go on. After 100 failures in a row it ends: the
     * storage fails, not the files. It also ends, between two files, when its thread is interrupted. Run it again for the
     * rest. A save and a re-encryption of one file wait for each other inside this instance only: no other instance or
     * process may change the files meanwhile, or its change could be lost.
     *
     * @return the number of files encrypted again
     * @throws StorageException if a file could not be encrypted again, the files can't be listed or the thread was
     *                          interrupted; the files encrypted until then stay so
     * @throws IllegalStateException if {@link #init()} was not called
     */
    public long reencrypt() throws StorageException {
        Opened current = opened();
        return new FileByFile("re-encryption", "encrypted again")
                .run(current.original(), id -> reencryptFile(current, id));
    }

    private boolean reencryptFile(Opened current, Long id) throws StorageException {
        return locks.withLock(id, () -> {
            try (InputStream stored = current.original().readAsStream(id)) {
                byte[] header = stored.readNBytes(EncryptedFormat.HEADER);
                SecretKey fileKey = fileKey(current, id, header);
                if (EncryptedFormat.keyId(header).equals(current.key().id())) {
                    return false;
                }
                current.original().save(id, encrypted(current, id, decrypted(stored, fileKey, header, id, 0)));
                return true;
            } catch (StorageFileNotFoundException e) {
                return false; // deleted since it was listed
            } catch (IOException e) {
                throw unreadable(id, e);
            }
        });
    }

    private byte[] newHeader(Opened current) {
        byte[] salt = new byte[EncryptionKey.LENGTH];
        random.nextBytes(salt);
        return EncryptedFormat.header(current.key(), salt);
    }

    private static ChunkCipher encrypting(Opened current, Long id, byte[] header) {
        return new ChunkCipher(Cipher.ENCRYPT_MODE, current.key().fileKey(EncryptedFormat.salt(header)), header, id, 0);
    }

    private ChunkInputStream encrypted(Opened current, Long id, InputStream content) {
        byte[] header = newHeader(current);
        return new ChunkInputStream(content, encrypting(current, id, header), header);
    }

    /**
     * The key of the file with this header, if it is one of ours and its main key is set.
     */
    private static SecretKey fileKey(Opened current, Long id, byte[] header)
            throws StorageException, DamagedChunkException {
        if (!EncryptedFormat.isEncrypted(header)) {
            throw new StorageException("The file for id '" + id + "' is not encrypted", id);
        }
        if (header.length < EncryptedFormat.HEADER) {
            throw new DamagedChunkException("The file is shorter than its header");
        }
        if (EncryptedFormat.version(header) != EncryptedFormat.VERSION) {
            throw new StorageException("The file for id '" + id + "' is encrypted in format "
                    + EncryptedFormat.version(header) + ", which this version of the library can't read", id);
        }
        EncryptionKey mainKey = current.keysById().get(EncryptedFormat.keyId(header));
        if (mainKey == null) {
            throw new StorageException("The file for id '" + id + "' is encrypted with the key "
                    + EncryptedFormat.keyId(header) + ", which is not set", id);
        }
        return mainKey.fileKey(EncryptedFormat.salt(header));
    }

    private static ChunkInputStream decrypted(InputStream chunks, SecretKey fileKey, byte[] header, Long id,
                                              long firstChunk) {
        return new ChunkInputStream(chunks, new ChunkCipher(Cipher.DECRYPT_MODE, fileKey, header, id, firstChunk));
    }

    private static StorageException unreadable(Long id, IOException e) {
        return e instanceof DamagedChunkException ? new StorageFileDamagedException(id, e)
                : new StorageException("Can't read file for id '" + id + "'", e, id);
    }

    /**
     * {@inheritDoc}
     * <p>
     * Encrypts the stream into the original storage as it is read, on the calling thread. The result counts and hashes
     * the bytes before the encryption.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        Opened current = openedFor(id, in);
        return locks.withLock(id, () -> {
            DigestInputStream hashed = Sha256.digesting(in);
            ChunkInputStream encrypted = encrypted(current, id, hashed);
            current.original().save(id, encrypted);
            return new SaveResult(encrypted.getBytesRead(), Sha256.hex(hashed.getMessageDigest()));
        });
    }

    /**
     * {@inheritDoc}
     * <p>
     * Encrypts what the writer writes into the original storage, on the calling thread.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException if the original storage can't save from a writer
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public SaveResult write(Long id, ContentWriter writer) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened current = opened();
        return locks.withLock(id, () -> {
            HashingOutputStream[] content = new HashingOutputStream[1];
            current.original().write(id, out -> {
                // The salt is made here: if the original storage runs this twice, no nonce is used twice with a key.
                byte[] header = newHeader(current);
                EncryptingOutputStream encrypted =
                        new EncryptingOutputStream(out, encrypting(current, id, header), header);
                content[0] = new HashingOutputStream(encrypted);
                writer.writeTo(content[0]);
                encrypted.finish();
            });
            return content[0].result();
        });
    }

    /**
     * {@inheritDoc}
     * <p>
     * Encrypts the stream into a file staged in the original storage.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws UnsupportedOperationException if the original storage can't stage a file
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        Opened current = openedFor(id, in);
        DigestInputStream hashed = Sha256.digesting(in);
        ChunkInputStream encrypted = encrypted(current, id, hashed);
        StagedSave staged = current.original().stage(id, encrypted);
        SaveResult result = new SaveResult(encrypted.getBytesRead(), Sha256.hex(hashed.getMessageDigest()));
        return new StagedSave() {
            @Override
            public SaveResult getResult() {
                return result;
            }

            @Override
            public void commit() throws StorageException {
                locks.withLock(id, () -> {
                    staged.commit();
                    return null;
                });
            }

            @Override
            public void discard() {
                staged.discard();
            }
        };
    }

    @Override
    public void read(Long id, OutputStream out) throws StorageException {
        try (InputStream in = readAsStream(id)) {
            in.transferTo(out);
        } catch (IOException e) {
            throw unreadable(id, e);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * The first 64 KB are checked before the stream is given; the rest as it is read, so a damaged file can fail in the
     * middle or at the end of the stream, with an {@link IOException}.
     *
     * @throws StorageFileDamagedException if the beginning of the file is not what was saved
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        Opened current = opened();
        InputStream stored = current.original().readAsStream(id);
        try {
            byte[] header = stored.readNBytes(EncryptedFormat.HEADER);
            ChunkInputStream content = decrypted(stored, fileKey(current, id, header), header, id, 0);
            content.advance();
            return content;
        } catch (IOException e) {
            closeQuietly(stored, e);
            throw unreadable(id, e);
        } catch (StorageException | RuntimeException e) {
            closeQuietly(stored, e);
            throw e;
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * Reads the chunks with the end from the original storage and decrypts them; the size is proved by the last one.
     *
     * @throws StorageFileDamagedException if the end of the file is not what was saved
     * @throws UnsupportedOperationException if the original storage can't read the end of a file alone
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public FileTail readTail(Long id, int maxBytes) throws StorageException {
        Opened current = opened();
        if (maxBytes < 0) {
            throw new IllegalArgumentException("The number of bytes must not be negative: " + maxBytes);
        }
        // So many chunks hold the end wherever it begins, and with the header a short file is read at once.
        int storedBytes = (int) Math.min(Integer.MAX_VALUE,
                EncryptedFormat.HEADER + (maxBytes / EncryptedFormat.CHUNK + 2L) * EncryptedFormat.STORED_CHUNK);
        FileTail stored = current.original().readTail(id, storedBytes);
        while (true) {
            try {
                return decryptedTail(current, id, stored, maxBytes);
            } catch (DamagedChunkException e) {
                // The header is read after the end: if the file was replaced between them, they don't fit together.
                FileTail again = current.original().readTail(id, storedBytes);
                if (Arrays.equals(again.bytes(), stored.bytes())) {
                    throw new StorageFileDamagedException(id, e);
                }
                stored = again;
            } catch (IOException e) {
                throw unreadable(id, e);
            }
        }
    }

    private static FileTail decryptedTail(Opened current, Long id, FileTail stored, int maxBytes)
            throws StorageException, IOException {
        byte[] header;
        if (stored.bytes().length == stored.fileSize()) {
            header = Arrays.copyOf(stored.bytes(), Math.min(stored.bytes().length, EncryptedFormat.HEADER));
        } else {
            try (InputStream in = current.original().readAsStream(id)) {
                header = in.readNBytes(EncryptedFormat.HEADER);
            }
        }
        SecretKey fileKey = fileKey(current, id, header);
        long size = EncryptedFormat.contentSize(stored.fileSize());
        long from = Math.max(0, size - maxBytes);
        long firstChunk = Math.min(from / EncryptedFormat.CHUNK, EncryptedFormat.lastChunk(size));
        int storedLength = (int) (stored.fileSize() - EncryptedFormat.HEADER
                - firstChunk * EncryptedFormat.STORED_CHUNK);
        try (InputStream content = decrypted(new ByteArrayInputStream(stored.bytes(),
                stored.bytes().length - storedLength, storedLength), fileKey, header, id, firstChunk)) {
            content.skipNBytes(from - firstChunk * EncryptedFormat.CHUNK);
            // To the end of the file, even if nothing is asked for: the last chunk proves the size.
            return new FileTail(size, content.readAllBytes());
        }
    }

    /**
     * {@inheritDoc}
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened current = opened();
        locks.withLock(id, () -> {
            current.original().delete(id);
            return null;
        });
    }

    /**
     * {@inheritDoc}
     * <p>
     * Computed from the size of the stored file, without reading and checking it: it is wrong for a file that is not
     * encrypted, and a damaged file fails when it is read.
     *
     * @throws StorageFileDamagedException if no encrypted file has the size of the stored one
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public long size(Long id) throws StorageException {
        long stored = opened().original().size(id);
        try {
            return stored == 0 ? 0 : EncryptedFormat.contentSize(stored);
        } catch (DamagedChunkException e) {
            throw new StorageFileDamagedException(id, e);
        }
    }

    @Override
    public boolean isExists(Long id) throws StorageException {
        return opened().original().isExists(id);
    }

    @Override
    public void forEachId(IdAction action) throws StorageException {
        opened().original().forEachId(action);
    }

    @Override
    public void rebuild() throws StorageException {
        opened().original().rebuild();
    }

    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        return opened().original().getStorageInfo();
    }

    private static void closeQuietly(InputStream in, Exception failure) {
        try {
            in.close();
        } catch (IOException | RuntimeException e) {
            failure.addSuppressed(e);
        }
    }
}
