// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#ifndef STORAGE_LEVELDB_INCLUDE_DB_H_
#define STORAGE_LEVELDB_INCLUDE_DB_H_

#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "leveldb/export.h"
#include "leveldb/iterator.h"
#include "leveldb/options.h"

namespace leveldb {

// Update CMakeLists.txt if you change these
static const int kMajorVersion = 1;
static const int kMinorVersion = 23;

struct Options;
struct ReadOptions;
struct WriteOptions;
class WriteBatch;

// Abstract handle to particular state of a DB.
// A Snapshot is an immutable object and can therefore be safely
// accessed from multiple threads without any external synchronization.
class LEVELDB_EXPORT Snapshot {
 protected:
  virtual ~Snapshot();
};

// A range of keys
struct LEVELDB_EXPORT Range {
  Range() = default;
  Range(const Slice& s, const Slice& l) : start(s), limit(l) {}

  Slice start;  // Included in the range
  Slice limit;  // Not included in the range
};

// A DB is a persistent ordered map from keys to values.
// A DB is safe for concurrent access from multiple threads without
// any external synchronization.
class LEVELDB_EXPORT DB {
 public:
  // Open the database with the specified "name".
  // Stores a pointer to a heap-allocated database in *dbptr and returns
  // OK on success.
  // Stores nullptr in *dbptr and returns a non-OK status on error.
  // Caller should delete *dbptr when it is no longer needed.
  static Status Open(const Options& options, const std::string& name,
                     DB** dbptr);

  DB() = default;

  DB(const DB&) = delete;
  DB& operator=(const DB&) = delete;

  virtual ~DB();

  // Set the database entry for "key" to "value".  Returns OK on success,
  // and a non-OK status on error.
  // Note: consider setting options.sync = true.
  virtual Status Put(const WriteOptions& options, const Slice& key,
                     const Slice& value) = 0;

  // Remove the database entry (if any) for "key".  Returns OK on
  // success, and a non-OK status on error.  It is not an error if "key"
  // did not exist in the database.
  // Note: consider setting options.sync = true.
  virtual Status Delete(const WriteOptions& options, const Slice& key) = 0;

  // Apply the specified updates to the database.
  // Returns OK on success, non-OK on failure.
  // Note: consider setting options.sync = true.
  virtual Status Write(const WriteOptions& options, WriteBatch* updates) = 0;

  // If the database contains an entry for "key" store the
  // corresponding value in *value and return OK.
  //
  // If there is no entry for "key" leave *value unchanged and return
  // a status for which Status::IsNotFound() returns true.
  //
  // May return some other Status on an error.
  virtual Status Get(const ReadOptions& options, const Slice& key,
                     std::string* value) = 0;

  // Return a heap-allocated iterator over the contents of the database.
  // The result of NewIterator() is initially invalid (caller must
  // call one of the Seek methods on the iterator before using it).
  //
  // Caller should delete the iterator when it is no longer needed.
  // The returned iterator should be deleted before this db is deleted.
  virtual Iterator* NewIterator(const ReadOptions& options) = 0;

  // Return a handle to the current DB state.  Iterators created with
  // this handle will all observe a stable snapshot of the current DB
  // state.  The caller must call ReleaseSnapshot(result) when the
  // snapshot is no longer needed.
  virtual const Snapshot* GetSnapshot() = 0;

  // Release a previously acquired snapshot.  The caller must not
  // use "snapshot" after this call.
  virtual void ReleaseSnapshot(const Snapshot* snapshot) = 0;

  // DB implementations can export properties about their state
  // via this method.  If "property" is a valid property understood by this
  // DB implementation, fills "*value" with its current value and returns
  // true.  Otherwise returns false.
  //
  //
  // Valid property names include:
  //
  //  "leveldb.num-files-at-level<N>" - return the number of files at level <N>,
  //     where <N> is an ASCII representation of a level number (e.g. "0").
  //  "leveldb.stats" - returns a multi-line string that describes statistics
  //     about the internal operation of the DB.
  //  "leveldb.sstables" - returns a multi-line string that describes all
  //     of the sstables that make up the db contents.
  //  "leveldb.approximate-memory-usage" - returns the approximate number of
  //     bytes of memory in use by the DB.
  virtual bool GetProperty(const Slice& property, std::string* value) = 0;

  // For each i in [0,n-1], store in "sizes[i]", the approximate
  // file system space used by keys in "[range[i].start .. range[i].limit)".
  //
  // Note that the returned sizes measure file system space usage, so
  // if the user data compresses by a factor of ten, the returned
  // sizes will be one-tenth the size of the corresponding user data size.
  //
  // The results may not include the sizes of recently written data.
  virtual void GetApproximateSizes(const Range* range, int n,
                                   uint64_t* sizes) = 0;

  // Compact the underlying storage for the key range [*begin,*end].
  // In particular, deleted and overwritten versions are discarded,
  // and the data is rearranged to reduce the cost of operations
  // needed to access the data.  This operation should typically only
  // be invoked by users who understand the underlying implementation.
  //
  // begin==nullptr is treated as a key before all keys in the database.
  // end==nullptr is treated as a key after all keys in the database.
  // Therefore the following call will compact the entire database:
  //    db->CompactRange(nullptr, nullptr);
  virtual void CompactRange(const Slice* begin, const Slice* end) = 0;
};

// Destroy the contents of the specified database.
// Be very careful using this method.
//
// Note: For backwards compatibility, if DestroyDB is unable to list the
// database files, Status::OK() will still be returned masking this failure.
LEVELDB_EXPORT Status DestroyDB(const std::string& name,
                                const Options& options);

// If a DB cannot be opened, you may attempt to call this method to
// resurrect as much of the contents of the database as possible.
// Some data may be lost, so be careful when calling this function
// on a database that contains important information.
//
// The two-argument overload keeps the historical best-effort behavior:
// it returns OK when a reopenable database is produced, even if some
// records had to be dropped.  Use the three-argument overload (or inspect
// RepairReport) to learn exactly what was recovered and what was lost.
LEVELDB_EXPORT Status RepairDB(const std::string& dbname,
                               const Options& options);

// Machine-readable kind codes for RepairCorruption::kind.  New codes may be
// added; callers should treat unknown codes as corruption and rely on the
// human-readable `reason` for details.
static const char kRepairCorruptTruncated[] = "truncated";
static const char kRepairCorruptChecksum[] = "checksum_mismatch";
static const char kRepairCorruptBadFooter[] = "bad_footer";
static const char kRepairCorruptMissingFile[] = "missing_table_file";
static const char kRepairCorruptBadHandle[] = "bad_block_handle";
static const char kRepairCorruptBadBlock[] = "bad_block";
static const char kRepairCorruptUnparsableKey[] = "unparsable_key";
static const char kRepairCorruptLogRecord[] = "log_record_corruption";
static const char kRepairCorruptIo[] = "io_error";

// Describes the first corruption encountered in one file during repair.
// All offsets are absolute byte offsets within `file`.  When the exact byte
// cannot be pinpointed, `offset` is the start of the affected block (or the
// truncation point / file size for a truncated tail).
struct LEVELDB_EXPORT RepairCorruption {
  RepairCorruption() : offset(0), file_size(0) {}

  std::string file;       // Path of the affected file.
  uint64_t offset;        // First bad offset (see above).
  uint64_t file_size;     // File size observed when the problem was found.
  std::string kind;       // One of the kRepairCorrupt* codes.
  std::string reason;      // Stable, human-readable explanation (Status text).
};

// Per-table repair outcome.
struct LEVELDB_EXPORT RepairTableReport {
  RepairTableReport()
      : number(0),
        file_size(0),
        recovered_records(0),
        lost_records(0),
        healthy(true),
        rebuilt(false) {}

  uint64_t number;                    // Table file number (e.g. 5 -> 000005.ldb).
  std::string file_name;              // Basename of the table file.
  uint64_t file_size;                 // Size of the table after repair.
  uint64_t recovered_records;         // Records copied into the final table.
  uint64_t lost_records;              // Records that could not be recovered.
  bool healthy;                       // No corruption was found in this table.
  bool rebuilt;                       // A replacement table was written.
  std::string salvage_mode;           // "index", "raw_blocks", or "none".
  RepairCorruption first_corruption;  // First problem in this table (empty if healthy).
};

// Detailed, stable result of RepairDB(dbname, options, &report).
//
// The report is filled even when the returned Status is not OK.  Counts are
// exact for the records that end up in the repaired, reopenable database;
// `lost_records` counts records observed in damaged regions that could not be
// salvaged.  The same corrupted fixture repaired repeatedly (or copied and
// repaired again) yields identical counts and offsets.
struct LEVELDB_EXPORT RepairReport {
  RepairReport()
      : ok(true),
        reopenable(true),
        files_scanned(0),
        tables_total(0),
        tables_healthy(0),
        tables_rebuilt(0),
        tables_unrecoverable(0),
        logs_converted(0),
        recovered_records(0),
        lost_records(0),
        lost_table_references(0),
        recovered_bytes(0) {}

  // False when at least one referenced table could not be accounted for
  // (missing file, or a non-empty table from which zero records were
  // salvaged).  In that case RepairDB returns a non-OK Status as well; the
  // database is still written with everything that could be recovered and
  // remains reopenable.
  bool ok;
  // True when the repair installed a MANIFEST that DB::Open can read.
  bool reopenable;

  uint64_t files_scanned;             // Table/log/descriptor files considered.
  uint64_t tables_total;              // Table files found in the directory.
  uint64_t tables_healthy;            // Tables scanned without corruption.
  uint64_t tables_rebuilt;            // Tables rewritten after corruption.
  uint64_t tables_unrecoverable;       // Tables with no salvageable records.
  uint64_t logs_converted;            // Log files converted into tables.

  uint64_t recovered_records;         // Total records in installed tables.
  uint64_t lost_records;              // Total unrecoverable records.
  uint64_t lost_table_references;    // Manifest references with no table file.
  uint64_t recovered_bytes;           // Total bytes of installed table files.

  // First corruption across the whole repair (smallest file number order).
  RepairCorruption first_corruption;
  // One entry per table file, in ascending file-number order.
  std::vector<RepairTableReport> tables;

  // One-line, stable human-readable summary including all required numbers.
  std::string Summary() const;
};

// Repair the database and report observable results.  See RepairReport.
// If `report` is nullptr this is equivalent to the two-argument RepairDB.
LEVELDB_EXPORT Status RepairDB(const std::string& dbname,
                               const Options& options, RepairReport* report);

}  // namespace leveldb

#endif  // STORAGE_LEVELDB_INCLUDE_DB_H_
