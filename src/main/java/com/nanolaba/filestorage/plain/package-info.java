/**
 * Storages on disk: {@link com.nanolaba.filestorage.plain.FileStorage} with a file for every id, its statistics
 * by day ({@link com.nanolaba.filestorage.plain.FileStorageInfo}), the layout of its files on disk
 * ({@link com.nanolaba.filestorage.plain.StorageLayout}), {@link com.nanolaba.filestorage.plain.ReadOnlyFileStorage}
 * for a root this process only reads, {@link com.nanolaba.filestorage.plain.RecordStorage}, which keeps tiny files as
 * records of a few large ones, {@link com.nanolaba.filestorage.plain.PackStorage}, which keeps small files of any size
 * and id one after another in a few large ones ({@link com.nanolaba.filestorage.plain.PackExport} takes them out of a
 * backup), and {@link com.nanolaba.filestorage.plain.DeduplicatingStorage}, which keeps equal files once
 * ({@link com.nanolaba.filestorage.plain.DeduplicatingStorageInfo} tells what that saves).
 */
package com.nanolaba.filestorage.plain;
