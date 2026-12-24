/**
 * A store of files ("blobs") identified by a {@code Long} id: the {@link com.nanolaba.filestorage.IStorage} contract,
 * what a save returns, the statistics of a storage and its exceptions.
 * <p>
 * The storages are in the subpackages: {@link com.nanolaba.filestorage.plain.FileStorage} keeps every file as a file
 * on disk, {@link com.nanolaba.filestorage.plain.RecordStorage} keeps tiny ones as records of a few files,
 * {@link com.nanolaba.filestorage.plain.PackStorage} keeps small ones one after another in a few large files,
 * {@link com.nanolaba.filestorage.plain.DeduplicatingStorage} keeps equal ones once,
 * {@link com.nanolaba.filestorage.plain.ReadOnlyFileStorage} reads a root another process writes,
 * {@link com.nanolaba.filestorage.gzip.GzipProxyStorage} keeps the files gzip-compressed in another storage,
 * {@link com.nanolaba.filestorage.encrypted.EncryptedProxyStorage} keeps them encrypted there,
 * {@link com.nanolaba.filestorage.memory.MemoryStorage} keeps them in memory and
 * {@link com.nanolaba.filestorage.fallback.FallbackStorage} moves an application from one storage to another.
 */
package com.nanolaba.filestorage;
