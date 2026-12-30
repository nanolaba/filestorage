# Results of the benchmark

What [Benchmark](Benchmark.java) printed on 2026-12-30 for the code of 2.0-SNAPSHOT, on a desktop computer with an AMD Ryzen 5 5600X, 64 GB of memory and SSDs. It ran twice on each system: where the runs differ, both numbers are here, as `first / second`. The README quotes these numbers, rounded.

Other programs of the computer took 5 to 11% of the processors meanwhile; a run where they took more than 15% was repeated. Differences of some tens of percent say nothing: look at the many-fold ones.

- The 64 MB and the 8 MB are compressed and hashed, but not written to a disk. A time is the median of several runs.
- The 100,000 files are saved without `syncOnSave`, by 8 threads. The counts include the root and what a storage keeps for itself, such as `storage.properties`. The space is what `du` counts: the blocks of the disk, those of the directories too. It is measured on Linux only.
- The last table is about the disk: every save is forced to it. The disk of WSL is a file on a disk of Windows, so a Linux on a disk of its own may be faster.

## Linux

Linux 6.18.58.1-microsoft-standard-WSL2, amd64, 12 processors, Java 17.0.21.1+2 (OpenJDK 64-Bit Server VM), ext4. A Debian in WSL 2.

### 64 MB of random bytes

| | Time, ms | Stored, bytes |
|---|---:|---:|
| only the SHA-256 | 40 | |
| `skipIncompressible` = `true` | 48 / 47 | 67,119,156 |
| `skipIncompressible` = `false` | 1704 / 1424 | 67,129,391 |

### 8 MB of text, the sources of this project

| Level | Time, ms | Stored, bytes |
|---|---:|---:|
| 1 | 99 / 73 | 2,341,146 |
| 6 | 280 / 224 | 1,785,001 |
| 9 | 696 / 619 | 1,763,098 |

### 100,000 values of up to 7 bytes, ids from 1,000,000

| Storage | Files | Directories | On the disk, MB | Listing all ids, ms |
|---|---:|---:|---:|---:|
| `FileStorage` | 100,001 | 10,011 | 429.9 | 885 / 465 |
| `RecordStorage` | 3 | 1 | 3.1 | 10 |

### 100,000 files of 2 to 6 KB, ids from 1,000,000

| Storage | Files | Directories | On the disk, MB | Listing all ids, ms |
|---|---:|---:|---:|---:|
| `FileStorage` | 100,001 | 10,011 | 624.7 | 818 / 466 |
| `PackStorage` | 5 | 1 | 397.1 | 28 / 7 |

### Saves of 3 KB with `syncOnSave`, per second

| Storage | 1 thread | 8 threads |
|---|---:|---:|
| `FileStorage` | 372 / 380 | 959 / 1,401 |
| `PackStorage` | 572 / 718 | 748 / 596 |

## Windows

Windows 10 10.0, amd64, 12 processors, Java 17.0.2+8-86 (OpenJDK 64-Bit Server VM), NTFS.

### 64 MB of random bytes

| | Time, ms | Stored, bytes |
|---|---:|---:|
| only the SHA-256 | 35 | |
| `skipIncompressible` = `true` | 46 | 67,119,156 |
| `skipIncompressible` = `false` | 1494 / 1657 | 67,129,391 |

### 8 MB of text, the sources of this project

| Level | Time, ms | Stored, bytes |
|---|---:|---:|
| 1 | 76 / 78 | 2,343,126 |
| 6 | 231 / 237 | 1,787,219 |
| 9 | 621 / 652 | 1,765,302 |

### 100,000 values of up to 7 bytes, ids from 1,000,000

| Storage | Files | Directories | On the disk, MB | Listing all ids, ms |
|---|---:|---:|---:|---:|
| `FileStorage` | 100,001 | 10,011 | not measured | 914 / 847 |
| `RecordStorage` | 3 | 1 | not measured | 6 / 7 |

### 100,000 files of 2 to 6 KB, ids from 1,000,000

| Storage | Files | Directories | On the disk, MB | Listing all ids, ms |
|---|---:|---:|---:|---:|
| `FileStorage` | 100,001 | 10,011 | not measured | 952 / 865 |
| `PackStorage` | 5 | 1 | not measured | 26 / 28 |

### Saves of 3 KB with `syncOnSave`, per second

| Storage | 1 thread | 8 threads |
|---|---:|---:|
| `FileStorage` | 851 / 800 | 2,049 / 1,971 |
| `PackStorage` | 1,757 / 1,741 | 1,730 / 1,732 |
