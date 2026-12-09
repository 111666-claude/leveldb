// Copyright (c) 2011 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.
//
// We recover the contents of the descriptor from the other files we find.
// (1) Any log files are first converted to tables
// (2) We scan every table to compute
//     (a) smallest/largest for the table
//     (b) largest sequence number in the table
//     (c) exactly how many records were recovered and where corruption is
// (3) We generate descriptor contents:
//      - log number is set to zero
//      - next-file-number is set to 1 + largest file number we found
//      - last-sequence-number is set to largest sequence# found across
//        all tables (see 2c)
//      - compaction pointers are cleared
//      - every healthy/repaired table file is added at level 0
//
// Unlike the historical implementation, a table whose footer or index is
// destroyed by a tail truncation is salvaged by walking its intact data
// blocks directly instead of being silently dropped.  Every repair produces
// a RepairReport with exact recovered/lost counts, the first bad offset and a
// machine-readable reason; unrecoverable damage makes RepairDB return a
// non-OK Status instead of a silent empty success.

#include "db/builder.h"
#include "db/db_impl.h"
#include "db/dbformat.h"
#include "db/filename.h"
#include "db/log_reader.h"
#include "db/log_writer.h"
#include "db/memtable.h"
#include "db/table_cache.h"
#include "db/version_edit.h"
#include "db/write_batch_internal.h"
#include "leveldb/comparator.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "table/block.h"
#include "table/format.h"
#include "util/coding.h"
#include "util/crc32c.h"

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <set>
#include <string>
#include <vector>

namespace leveldb {

namespace {

std::string BaseName(const std::string& path) {
  const char* slash = strrchr(path.c_str(), '/');
  return slash == nullptr ? path : std::string(slash + 1);
}

RepairCorruption MakeCorruption(const std::string& file, uint64_t offset,
                                 uint64_t file_size, const char* kind,
                                 const std::string& reason) {
  RepairCorruption c;
  c.file = file;
  c.offset = offset;
  c.file_size = file_size;
  c.kind = kind ? kind : kRepairCorruptBadBlock;
  c.reason = reason;
  return c;
}

// Keep the event with the smallest absolute offset.  Events with offset 0
// (location unknown) never replace a located event.
void NoteFirstEvent(RepairCorruption* first, const RepairCorruption& event) {
  if (first->kind.empty()) {
    *first = event;
    return;
  }
  if (event.offset != 0 && (first->offset == 0 || event.offset < first->offset)) {
    *first = event;
  }
}

const char* KindFromStatus(const Status& s) {
  const std::string msg = s.ToString();
  if (msg.find("truncated") != std::string::npos ||
      msg.find("too short") != std::string::npos ||
      msg.find("short read") != std::string::npos) {
    return kRepairCorruptTruncated;
  }
  if (msg.find("checksum") != std::string::npos ||
      msg.find("crc") != std::string::npos) {
    return kRepairCorruptChecksum;
  }
  if (msg.find("magic") != std::string::npos ||
      msg.find("footer") != std::string::npos ||
      msg.find("sstable") != std::string::npos) {
    return kRepairCorruptBadFooter;
  }
  if (msg.find("handle") != std::string::npos) {
    return kRepairCorruptBadHandle;
  }
  if (msg.find("block") != std::string::npos) {
    return kRepairCorruptBadBlock;
  }
  if (s.IsIOError()) {
    return kRepairCorruptIo;
  }
  return kRepairCorruptBadBlock;
}

class NullLogReporter : public log::Reader::Reporter {
 public:
  void Corruption(size_t /*bytes*/, const Status& /*status*/) override {}
};

// Collect every table file number referenced by the VersionEdit records in a
// manifest.  Used to detect references to table files that are missing from
// the directory ("表引用缺失").
Status CollectManifestReferences(Env* env, const std::string& path,
                                 std::set<uint64_t>* references) {
  SequentialFile* file = nullptr;
  Status s = env->NewSequentialFile(path, &file);
  if (!s.ok()) {
    return s;
  }
  NullLogReporter reporter;
  log::Reader reader(file, &reporter, true /*checksum*/, 0 /*initial_offset*/);
  std::string scratch;
  Slice record;
  while (reader.ReadRecord(&record, &scratch)) {
    VersionEdit edit;
    if (edit.DecodeFrom(record).ok()) {
      for (const auto& added : edit.GetNewFiles()) {
        references->insert(added.second.number);
      }
    }
  }
  delete file;
  return Status::OK();
}

// Decode the entries of a block prefix that does not include its restart
// array or trailer (e.g. the tail of a truncated table).  Entries are
// self-delimiting; only entries whose complete encoding is present are
// emitted.  Mirrors Block::Iter's forward decoding.  If the prefix ends in
// the middle of an entry, *has_partial_entry is set to true.
template <class EmitEntry>
uint64_t DecodeBlockPrefix(const char* data, size_t limit, EmitEntry emit,
                            bool* has_partial_entry = nullptr) {
  if (has_partial_entry != nullptr) *has_partial_entry = false;
  std::string key;
  size_t p = 0;
  uint64_t count = 0;
  while (p < limit) {
    if (limit - p < 3) {
      if (has_partial_entry != nullptr) *has_partial_entry = true;
      break;
    }
    uint32_t shared = static_cast<uint8_t>(data[p]);
    uint32_t non_shared = static_cast<uint8_t>(data[p + 1]);
    uint32_t value_length = static_cast<uint8_t>(data[p + 2]);
    const char* q;
    if ((shared | non_shared | value_length) < 128) {
      // All three lengths fit in a single varint byte.
      q = data + p + 3;
    } else {
      const char* end = data + limit;
      const char* ptr = data + p;
      if ((ptr = GetVarint32Ptr(ptr, end, &shared)) == nullptr) {
        if (has_partial_entry != nullptr) *has_partial_entry = true;
        break;
      }
      if ((ptr = GetVarint32Ptr(ptr, end, &non_shared)) == nullptr) {
        if (has_partial_entry != nullptr) *has_partial_entry = true;
        break;
      }
      if ((ptr = GetVarint32Ptr(ptr, end, &value_length)) == nullptr) {
        if (has_partial_entry != nullptr) *has_partial_entry = true;
        break;
      }
      q = ptr;
    }
    size_t key_delta_start = static_cast<size_t>(q - data);
    if (key_delta_start > limit || limit - key_delta_start < non_shared) {
      if (has_partial_entry != nullptr) *has_partial_entry = true;
      break;
    }
    size_t value_start = key_delta_start + non_shared;
    if (limit - value_start < value_length) {
      if (has_partial_entry != nullptr) *has_partial_entry = true;
      break;
    }
    if (key.size() < shared || non_shared == 0) {
      // A real block entry always carries a non-empty key delta; a zero
      // length here means we are decoding restart-array/trailer bytes.
      if (has_partial_entry != nullptr) *has_partial_entry = true;
      break;
    }
    key.resize(shared);
    key.append(q, non_shared);
    Slice value(q + non_shared, value_length);
    emit(Slice(key.data(), key.size()), value);
    ++count;
    p = value_start + value_length;
  }
  return count;
}

void UpdateMetadata(InternalKey* smallest, InternalKey* largest,
                    bool* have_key, SequenceNumber* max_sequence, Slice key) {
  ParsedInternalKey parsed;
  if (ParseInternalKey(key, &parsed)) {
    if (!*have_key) {
      smallest->DecodeFrom(key);
      *have_key = true;
    }
    largest->DecodeFrom(key);
    if (parsed.sequence > *max_sequence) {
      *max_sequence = parsed.sequence;
    }
  }
}

struct TableInfo {
  FileMetaData meta;
  SequenceNumber max_sequence = 0;
};

// Result of the index-driven scan of one table.
struct IndexScanStats {
  bool index_readable = false;   // Footer handles + index block read OK.
  bool footer_corrupt = false;   // Footer failed strict decoding.
  bool corrupted = false;        // Any block/footer problem.
  uint64_t entries = 0;          // Entries in readable blocks (pass 1).
  uint64_t copied = 0;           // Entries handed to the rebuild builder.
  uint64_t lost = 0;             // Entries in blocks that could not be read.
  uint64_t failed_blocks = 0;
  RepairCorruption first_event;
  bool have_meta = false;
  InternalKey smallest;
  InternalKey largest;
  SequenceNumber max_sequence = 0;
};

class Repairer {
 public:
  Repairer(const std::string& dbname, const Options& options,
           RepairReport* report)
      : dbname_(dbname),
        env_(options.env),
        icmp_(options.comparator),
        ipolicy_(options.filter_policy),
        options_(SanitizeOptions(dbname, &icmp_, &ipolicy_, options)),
        owns_info_log_(options_.info_log != options.info_log),
        owns_cache_(options_.block_cache != options.block_cache),
        next_file_number_(1),
        report_(report ? report : &owned_report_) {
    // TableCache can be small since we expect each table to be opened once.
    table_cache_ = new TableCache(dbname_, options_, 10);
  }

  ~Repairer() {
    delete table_cache_;
    if (owns_info_log_) {
      delete options_.info_log;
    }
    if (owns_cache_) {
      delete options_.block_cache;
    }
  }

  Status Run() {
    RepairReport& report = *report_;
    Status status = FindFiles();
    if (status.ok()) {
      report.files_scanned = files_found_;
      DetectMissingReferences();
      ConvertLogFilesToTables();
      std::sort(table_numbers_.begin(), table_numbers_.end());
      ScanAllTables();
      status = WriteDescriptor();
    }
    FinalizeReport(status);

    if (status.ok() && hard_failure_) {
      const RepairCorruption& first = report.first_corruption;
      std::string detail = first.reason;
      if (!first.file.empty()) {
        detail += " (" + BaseName(first.file);
        if (first.offset != 0) {
          detail += " offset " + std::to_string(first.offset);
        }
        detail += ")";
      }
      status = Status::Corruption("repair could not recover all referenced data",
                                 detail);
    }

    Log(options_.info_log, "**** Repaired leveldb %s; %s ****",
        dbname_.c_str(), report.Summary().c_str());
    return status;
  }

 private:
  Status FindFiles() {
    std::vector<std::string> filenames;
    Status status = env_->GetChildren(dbname_, &filenames);
    if (!status.ok()) {
      return status;
    }
    files_found_ = static_cast<uint64_t>(filenames.size());
    if (filenames.empty()) {
      return Status::IOError(dbname_, "repair found no files");
    }

    uint64_t number;
    FileType type;
    for (size_t i = 0; i < filenames.size(); i++) {
      if (ParseFileName(filenames[i], &number, &type)) {
        if (type == kDescriptorFile) {
          manifests_.push_back(filenames[i]);
        } else {
          if (number + 1 > next_file_number_) {
            next_file_number_ = number + 1;
          }
          if (type == kLogFile) {
            logs_.push_back(number);
          } else if (type == kTableFile) {
            table_numbers_.push_back(number);
          } else {
            // Ignore other files
          }
        }
      }
    }
    std::sort(logs_.begin(), logs_.end());
    std::sort(table_numbers_.begin(), table_numbers_.end());
    return status;
  }

  // The regenerated manifest only lists tables we found and repaired.  If an
  // existing manifest references a table number whose file is gone, that data
  // is unrecoverable: record it and flag the repair instead of silently
  // dropping the reference.
  void DetectMissingReferences() {
    std::set<uint64_t> on_disk(table_numbers_.begin(), table_numbers_.end());
    std::set<uint64_t> referenced;
    for (const std::string& manifest : manifests_) {
      Status s = CollectManifestReferences(
          env_, dbname_ + "/" + manifest, &referenced);
      if (!s.ok()) {
        Log(options_.info_log, "Repair: cannot read manifest %s: %s",
            manifest.c_str(), s.ToString().c_str());
      }
    }
    for (uint64_t number : referenced) {
      if (on_disk.count(number) != 0) continue;
      RepairTableReport tr;
      tr.number = number;
      tr.file_name = BaseName(TableFileName(dbname_, number));
      tr.healthy = false;
      tr.salvage_mode = "none";
      tr.first_corruption = MakeCorruption(
          TableFileName(dbname_, number), 0, 0, kRepairCorruptMissingFile,
          "manifest references table #" + std::to_string(number) +
              " but no table file exists");
      report_->tables.push_back(tr);
      report_->lost_table_references++;
      hard_failure_ = true;
      Log(options_.info_log, "Table #%llu: missing referenced file",
          (unsigned long long)number);
    }
  }

  void ConvertLogFilesToTables() {
    for (size_t i = 0; i < logs_.size(); i++) {
      std::string logname = LogFileName(dbname_, logs_[i]);
      uint64_t ops = 0;
      RepairCorruption log_corruption;
      Status status = ConvertLogToTable(logs_[i], &ops, &log_corruption);
      if (status.ok()) {
        report_->logs_converted++;
      } else {
        Log(options_.info_log, "Log #%llu: ignoring conversion error: %s",
            (unsigned long long)logs_[i], status.ToString().c_str());
      }
      if (!log_corruption.kind.empty() && log_first_corruption_.kind.empty()) {
        log_first_corruption_ = log_corruption;
      }
      ArchiveFile(logname);
    }
  }

  Status ConvertLogToTable(uint64_t log, uint64_t* ops_saved,
                           RepairCorruption* first_corruption) {
    struct LogReporter : public log::Reader::Reporter {
      Env* env;
      Logger* info_log;
      uint64_t lognum;
      RepairCorruption* first;
      void Corruption(size_t bytes, const Status& s) override {
        // We print error messages for corruption, but continue repairing.
        Log(info_log, "Log #%llu: dropping %d bytes; %s",
            (unsigned long long)lognum, static_cast<int>(bytes),
            s.ToString().c_str());
        if (first != nullptr && first->kind.empty()) {
          *first = MakeCorruption(std::string(), 0, 0,
                                  kRepairCorruptLogRecord,
                                  s.ToString() + " (dropped " +
                                      std::to_string(bytes) + " bytes)");
        }
      }
    };

    // Open the log file
    std::string logname = LogFileName(dbname_, log);
    SequentialFile* lfile;
    Status status = env_->NewSequentialFile(logname, &lfile);
    if (!status.ok()) {
      return status;
    }

    // Create the log reader.
    LogReporter reporter;
    reporter.env = env_;
    reporter.info_log = options_.info_log;
    reporter.lognum = log;
    reporter.first = first_corruption;
    // We intentionally make log::Reader do checksumming so that
    // corruptions cause entire commits to be skipped instead of
    // propagating bad information (like overly large sequence numbers).
    log::Reader reader(lfile, &reporter, true /*do checksum*/,
                      0 /*initial_offset*/);

    // Read all the records and add to a memtable
    std::string scratch;
    Slice record;
    WriteBatch batch;
    MemTable* mem = new MemTable(icmp_);
    mem->Ref();
    uint64_t counter = 0;
    while (reader.ReadRecord(&record, &scratch)) {
      if (record.size() < 12) {
        reporter.Corruption(record.size(),
                            Status::Corruption("log record too small"));
        continue;
      }
      WriteBatchInternal::SetContents(&batch, record);
      status = WriteBatchInternal::InsertInto(&batch, mem);
      if (status.ok()) {
        counter += WriteBatchInternal::Count(&batch);
      } else {
        Log(options_.info_log, "Log #%llu: ignoring %s",
            (unsigned long long)log, status.ToString().c_str());
        status = Status::OK();  // Keep going with rest of file
      }
    }
    delete lfile;

    // Do not record a version edit for this conversion to a Table
    // since ExtractMetaData() will also generate edits.
    FileMetaData meta;
    meta.number = next_file_number_++;
    Iterator* iter = mem->NewIterator();
    status = BuildTable(dbname_, env_, options_, table_cache_, iter, &meta);
    delete iter;
    mem->Unref();
    mem = nullptr;
    *ops_saved = counter;
    if (status.ok()) {
      if (meta.file_size > 0) {
        table_numbers_.push_back(meta.number);
      }
    }
    Log(options_.info_log, "Log #%llu: %llu ops saved to Table #%llu %s",
        (unsigned long long)log, (unsigned long long)counter,
        (unsigned long long)meta.number, status.ToString().c_str());
    return status;
  }

  void ScanAllTables() {
    for (size_t i = 0; i < table_numbers_.size(); i++) {
      ScanTable(table_numbers_[i]);
    }
  }

  // ------------------------------------------------------------------
  // Table scanning and salvage
  // ------------------------------------------------------------------

  void ScanTable(uint64_t number) {
    RepairTableReport tr;
    tr.number = number;
    std::string fname = TableFileName(dbname_, number);
    uint64_t file_size = 0;
    Status status = env_->GetFileSize(fname, &file_size);
    if (!status.ok()) {
      // Try alternate file name.
      std::string alt = SSTTableFileName(dbname_, number);
      if (env_->GetFileSize(alt, &file_size).ok()) {
        fname = alt;
        status = Status::OK();
      }
    }
    tr.file_name = BaseName(fname);

    if (!status.ok()) {
      // The file was enumerated but can no longer be stat'ed.
      tr.healthy = false;
      tr.salvage_mode = "none";
      tr.first_corruption = MakeCorruption(
          TableFileName(dbname_, number), 0, 0, kRepairCorruptMissingFile,
          status.ToString());
      report_->tables.push_back(tr);
      hard_failure_ = true;
      ArchiveFile(TableFileName(dbname_, number));
      ArchiveFile(SSTTableFileName(dbname_, number));
      Log(options_.info_log, "Table #%llu: dropped: %s",
          (unsigned long long)number, status.ToString().c_str());
      return;
    }
    tr.file_size = file_size;

    RandomAccessFile* file = nullptr;
    status = env_->NewRandomAccessFile(fname, &file);
    if (!status.ok()) {
      tr.healthy = false;
      tr.salvage_mode = "none";
      tr.first_corruption = MakeCorruption(fname, 0, file_size,
                                            kRepairCorruptIo, status.ToString());
      report_->tables.push_back(tr);
      hard_failure_ = true;
      Log(options_.info_log, "Table #%llu: cannot open: %s",
          (unsigned long long)number, status.ToString().c_str());
      return;
    }

    IndexScanStats pass1;
    ScanIndexBlocks(file, fname, file_size, nullptr /*builder*/, &pass1);

    if (!pass1.index_readable) {
      // Footer or index is gone (typical tail truncation).  Salvage the
      // intact data blocks by walking the file directly and rebuild.
      bool installed = RawSalvageRebuild(number, fname, file_size, file,
                                         pass1.first_event, &tr);
      delete file;
      report_->tables.push_back(tr);
      if (!installed) {
        hard_failure_ = true;
      }
      return;
    }

    if (!pass1.corrupted) {
      // Healthy table: keep the original file byte-for-byte.
      TableInfo t;
      t.meta.number = number;
      t.meta.file_size = file_size;
      t.meta.smallest = pass1.smallest;
      t.meta.largest = pass1.largest;
      t.max_sequence = pass1.max_sequence;
      tables_.push_back(t);

      tr.healthy = true;
      tr.salvage_mode = "index";
      tr.recovered_records = pass1.entries;
      tr.lost_records = 0;
      tr.file_size = file_size;
      report_->tables.push_back(tr);
      delete file;
      Log(options_.info_log, "Table #%llu: %llu entries healthy",
          (unsigned long long)number, (unsigned long long)pass1.entries);
      return;
    }

    // Corruption inside otherwise index-addressable blocks: rebuild from the
    // readable blocks with a second streaming pass.
    bool installed = RebuildFromIndex(number, fname, file_size, file, pass1, &tr);
    delete file;
    report_->tables.push_back(tr);
    if (!installed) {
      hard_failure_ = true;
    }
  }

  // Walk footer -> index block -> every data block.  With builder == nullptr
  // this is the counting/metadata pass; with a builder it streams the
  // recovered records into a replacement table and recomputes metadata.
  void ScanIndexBlocks(RandomAccessFile* file, const std::string& fname,
                       uint64_t file_size, TableBuilder* builder,
                       IndexScanStats* st) {
    ReadOptions verify_opts;
    verify_opts.verify_checksums = true;

    // Read the fixed-size footer region.
    const size_t footer_bytes = std::min<uint64_t>(Footer::kEncodedLength,
                                                   file_size);
    std::string footer_buf(footer_bytes, '\0');
    Slice footer_slice;
    Status s = file->Read(file_size - footer_bytes, footer_bytes, &footer_slice,
                          &footer_buf[0]);
    if (!s.ok() || footer_slice.size() < Footer::kEncodedLength) {
      st->footer_corrupt = true;
      st->corrupted = true;
      NoteFirstEvent(&st->first_event,
                     MakeCorruption(fname, file_size, file_size,
                                    kRepairCorruptBadFooter,
                                    "table footer is truncated or unreadable"));
      return;
    }

    Footer footer;
    Slice footer_input(footer_slice.data(), footer_slice.size());
    Status footer_status = footer.DecodeFrom(&footer_input);
    if (!footer_status.ok()) {
      // The footer (and usually the index block) is gone or damaged, which is
      // exactly the tail-truncation case.  Do not speculate about handles in
      // the footer bytes: with a truncated file the 48-byte read window
      // overlaps ordinary data blocks and "decoded" handles would be garbage.
      // The raw block walk below recovers the intact data prefix and reports
      // the truncation point (current file size) as the first bad offset.
      st->footer_corrupt = true;
      st->corrupted = true;
      NoteFirstEvent(
          &st->first_event,
          MakeCorruption(fname, file_size, file_size,
                        footer_status.ToString().find("magic") !=
                                std::string::npos
                            ? kRepairCorruptBadFooter
                            : kRepairCorruptTruncated,
                        footer_status.ToString()));
      return;
    }
    BlockHandle index_handle = footer.index_handle();

    BlockContents index_contents;
    s = ReadBlock(file, verify_opts, index_handle, &index_contents);
    if (!s.ok()) {
      st->corrupted = true;
      NoteFirstEvent(&st->first_event,
                     MakeCorruption(fname, index_handle.offset(), file_size,
                                    KindFromStatus(s), s.ToString()));
      return;
    }
    st->index_readable = true;

    Block index_block(index_contents);
    Iterator* index_iter = index_block.NewIterator(&icmp_);
    for (index_iter->SeekToFirst(); index_iter->Valid(); index_iter->Next()) {
      BlockHandle data_handle;
      Slice handle_value = index_iter->value();
      if (!data_handle.DecodeFrom(&handle_value).ok()) {
        st->corrupted = true;
        NoteFirstEvent(&st->first_event,
                       MakeCorruption(fname, index_handle.offset(), file_size,
                                      kRepairCorruptBadHandle,
                                      "index entry has a bad block handle"));
        continue;
      }

      BlockContents block_contents;
      Status block_status =
          ReadBlock(file, verify_opts, data_handle, &block_contents);
      if (!block_status.ok()) {
        st->corrupted = true;
        st->failed_blocks++;
        NoteFirstEvent(
            &st->first_event,
            MakeCorruption(fname, data_handle.offset(), file_size,
                           KindFromStatus(block_status),
                           block_status.ToString()));
        st->lost += CountFailedBlockEntries(file, fname, data_handle, file_size);
        continue;
      }

      Block data_block(block_contents);
      Iterator* block_iter = data_block.NewIterator(&icmp_);
      for (block_iter->SeekToFirst(); block_iter->Valid();
           block_iter->Next()) {
        Slice key = block_iter->key();
        Slice value = block_iter->value();
        st->entries++;
        UpdateMetadata(&st->smallest, &st->largest, &st->have_meta,
                       &st->max_sequence, key);
        if (builder != nullptr) {
          builder->Add(key, value);
          st->copied++;
        }
      }
      Status iter_status = block_iter->status();
      delete block_iter;
      if (!iter_status.ok()) {
        st->corrupted = true;
        NoteFirstEvent(&st->first_event,
                       MakeCorruption(fname, data_handle.offset(), file_size,
                                      kRepairCorruptBadBlock,
                                      iter_status.ToString()));
      }
    }
    Status index_status = index_iter->status();
    delete index_iter;
    if (!index_status.ok()) {
      st->corrupted = true;
      NoteFirstEvent(&st->first_event,
                     MakeCorruption(fname, index_handle.offset(), file_size,
                                    kRepairCorruptBadBlock,
                                    index_status.ToString()));
    }
  }

  // Best-effort count of the records inside a block that failed checksum or
  // truncation validation, so the report can quantify the loss.
  uint64_t CountFailedBlockEntries(RandomAccessFile* file,
                                    const std::string& fname,
                                    const BlockHandle& handle,
                                    uint64_t file_size) {
    ReadOptions lenient;
    lenient.verify_checksums = false;
    BlockContents contents;
    Status s = ReadBlock(file, lenient, handle, &contents);
    if (s.ok()) {
      Block block(contents);
      uint64_t count = 0;
      Iterator* it = block.NewIterator(&icmp_);
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
        count++;
      }
      delete it;
      return count;
    }
    // The block is truncated before its trailer: count complete entries in the
    // available prefix.
    uint64_t wanted = handle.offset() + handle.size() + kBlockTrailerSize;
    uint64_t available = wanted > file_size ? file_size - handle.offset()
                                            : handle.size() + kBlockTrailerSize;
    if (available == 0) return 0;
    std::string buf(static_cast<size_t>(available), '\0');
    Slice got;
    if (!file->Read(handle.offset(), static_cast<size_t>(available), &got,
                    &buf[0]).ok()) {
      return 0;
    }
    size_t content_len =
        std::min<uint64_t>(handle.size(), static_cast<uint64_t>(got.size()));
    return DecodeBlockPrefix(got.data(), content_len,
                             [](Slice /*key*/, Slice /*value*/) {});
  }

  // Rebuild a corrupted-but-index-addressable table from its readable blocks.
  bool RebuildFromIndex(uint64_t number, const std::string& src,
                        uint64_t file_size, RandomAccessFile* file,
                        const IndexScanStats& pass1, RepairTableReport* tr) {
    std::string copy = TableFileName(dbname_, next_file_number_++);
    WritableFile* out = nullptr;
    Status s = env_->NewWritableFile(copy, &out);
    if (!s.ok()) {
      tr->first_corruption = MakeCorruption(src, pass1.first_event.offset,
                                            file_size, kRepairCorruptIo,
                                            s.ToString());
      return false;
    }
    TableBuilder* builder = new TableBuilder(options_, out);
    IndexScanStats pass2;
    ScanIndexBlocks(file, src, file_size, builder, &pass2);
    s = builder->Finish();
    uint64_t new_size = builder->FileSize();
    delete builder;
    if (s.ok()) {
      s = out->Close();
    }
    delete out;

    if (!s.ok() || pass2.copied == 0) {
      env_->RemoveFile(copy);
      tr->healthy = false;
      tr->rebuilt = false;
      tr->salvage_mode = "none";
      tr->first_corruption = pass1.first_event.kind.empty()
                                ? MakeCorruption(src, 0, file_size,
                                                 kRepairCorruptBadBlock,
                                                 "no records could be recovered")
                                : pass1.first_event;
      tr->lost_records = pass1.lost;
      Log(options_.info_log, "Table #%llu: rebuild failed: %s",
          (unsigned long long)number, s.ToString().c_str());
      return false;
    }

    if (!InstallRebuiltTable(number, src, copy, new_size, pass2, tr)) {
      return false;
    }
    tr->healthy = false;
    tr->rebuilt = true;
    tr->salvage_mode = "index";
    tr->recovered_records = pass2.copied;
    tr->lost_records = pass1.lost;
    tr->first_corruption = pass1.first_event;
    return true;
  }

  // Footer/index unusable: walk the file's data blocks directly, validate each
  // boundary with its CRC trailer, and stream the recovered records into a
  // replacement table.  Handles tail truncation without an index.
  bool RawSalvageRebuild(uint64_t number, const std::string& src,
                         uint64_t file_size, RandomAccessFile* file,
                         const RepairCorruption& footer_event,
                         RepairTableReport* tr) {
    std::string copy = TableFileName(dbname_, next_file_number_++);
    WritableFile* out = nullptr;
    Status s = env_->NewWritableFile(copy, &out);
    if (!s.ok()) {
      tr->first_corruption = MakeCorruption(src, footer_event.offset, file_size,
                                            kRepairCorruptIo, s.ToString());
      return false;
    }
    TableBuilder* builder = new TableBuilder(options_, out);

    uint64_t pos = 0;
    uint64_t recovered = 0;
    uint64_t lost = 0;
    bool have_meta = false;
    InternalKey smallest, largest;
    SequenceNumber max_sequence = 0;
    RepairCorruption first_event = footer_event;
    bool stopped_at_meta = false;

    while (pos + kBlockTrailerSize <= file_size) {
      uint64_t block_size = 0;
      uint8_t block_type = 0;
      bool found = FindBlockBoundary(file, pos, file_size, &block_size,
                                     &block_type);
      if (!found) {
        break;
      }

      BlockHandle handle;
      handle.set_offset(pos);
      handle.set_size(block_size);

      ReadOptions verify_opts;
      verify_opts.verify_checksums = true;
      BlockContents contents;
      Status rs = ReadBlock(file, verify_opts, handle, &contents);
      if (!rs.ok()) {
        NoteFirstEvent(
            &first_event,
            MakeCorruption(src, pos, file_size, KindFromStatus(rs),
                           rs.ToString()));
        break;
      }
      Block block(contents);

      // Classify the block before copying: the blocks after the data region
      // are the metaindex block (plain "filter.*" keys, or empty when no
      // filter policy is configured) and the index block.  The metaindex
      // block is the first non-data block in file order, so reaching it means
      // the data prefix is complete.
      uint64_t total_entries = 0;
      uint64_t parsable_keys = 0;
      Iterator* probe = block.NewIterator(&icmp_);
      for (probe->SeekToFirst(); probe->Valid(); probe->Next()) {
        total_entries++;
        ParsedInternalKey parsed;
        if (ParseInternalKey(probe->key(), &parsed)) {
          parsable_keys++;
        }
      }
      delete probe;
      if (total_entries == 0 || parsable_keys == 0) {
        stopped_at_meta = true;
        break;
      }

      Iterator* it = block.NewIterator(&icmp_);
      for (it->SeekToFirst(); it->Valid(); it->Next()) {
        Slice key = it->key();
        Slice value = it->value();
        builder->Add(key, value);
        recovered++;
        UpdateMetadata(&smallest, &largest, &have_meta, &max_sequence, key);
      }
      delete it;
      pos += block_size + kBlockTrailerSize;
    }

    // If the walk stopped in the middle of a final data block because the tail
    // was cut off, salvage the complete entries already present in the prefix.
    if (!stopped_at_meta && pos < file_size) {
      uint64_t tail_len = file_size - pos;
      std::string tail(static_cast<size_t>(tail_len), '\0');
      Slice got;
      if (file->Read(pos, static_cast<size_t>(tail_len), &got, &tail[0]).ok()) {
        bool partial_entry = false;
        DecodeBlockPrefix(
            got.data(), got.size(),
            [&](Slice key, Slice value) {
              builder->Add(key, value);
              recovered++;
              UpdateMetadata(&smallest, &largest, &have_meta, &max_sequence,
                             key);
            },
            &partial_entry);
        // The entry cut in half by the truncation is unrecoverable; records
        // that lived entirely in the removed tail cannot be counted from the
        // file and are reported as part of the same tail loss.
        if (partial_entry) {
          lost += 1;
        }
      }
      NoteFirstEvent(
          &first_event,
          MakeCorruption(src, file_size, file_size, kRepairCorruptTruncated,
                         "table tail is truncated; salvage scan ended at " +
                             std::to_string(pos)));
    } else if (first_event.kind.empty()) {
      NoteFirstEvent(&first_event,
                     MakeCorruption(src, file_size, file_size,
                                    kRepairCorruptBadFooter,
                                    "table footer missing"));
    }

    s = builder->Finish();
    uint64_t new_size = builder->FileSize();
    delete builder;
    if (s.ok()) {
      s = out->Close();
    }
    delete out;

    if (!s.ok() || recovered == 0) {
      env_->RemoveFile(copy);
      tr->healthy = false;
      tr->rebuilt = false;
      tr->salvage_mode = "none";
      tr->recovered_records = recovered;
      tr->lost_records = lost;
      tr->first_corruption = first_event.kind.empty()
                                 ? MakeCorruption(src, 0, file_size,
                                                  kRepairCorruptBadBlock,
                                                  "no records could be salvaged")
                                 : first_event;
      Log(options_.info_log,
          "Table #%llu: raw salvage recovered %llu records then failed: %s",
          (unsigned long long)number, (unsigned long long)recovered,
          s.ToString().c_str());
      return false;
    }

    IndexScanStats final_meta;
    final_meta.have_meta = have_meta;
    final_meta.smallest = smallest;
    final_meta.largest = largest;
    final_meta.max_sequence = max_sequence;
    if (!InstallRebuiltTable(number, src, copy, new_size, final_meta, tr)) {
      return false;
    }
    tr->healthy = false;
    tr->rebuilt = true;
    tr->salvage_mode = "raw_blocks";
    tr->recovered_records = recovered;
    tr->lost_records = lost;
    tr->first_corruption = first_event;
    Log(options_.info_log,
        "Table #%llu: raw salvage recovered %llu records (lost ~%llu)",
        (unsigned long long)number, (unsigned long long)recovered,
        (unsigned long long)lost);
    return true;
  }

  // Find the next block boundary at/after `pos` by trying candidate content
  // lengths and accepting the one whose trailer CRC validates.  The restart
  // array structure is used as a cheap prefilter for uncompressed blocks.
  bool FindBlockBoundary(RandomAccessFile* file, uint64_t pos,
                         uint64_t file_size, uint64_t* block_size,
                         uint8_t* block_type) {
    static const size_t kWindowCaps[] = {8 << 10, 32 << 10, 128 << 10,
                                        1 << 20};
    for (size_t cap : kWindowCaps) {
      size_t want = static_cast<size_t>(
          std::min<uint64_t>(cap, file_size - pos));
      if (want < kBlockTrailerSize) return false;
      std::string buf(want, '\0');
      Slice got;
      Status s = file->Read(pos, want, &got, &buf[0]);
      if (!s.ok() || got.size() < kBlockTrailerSize) return false;
      const char* base = got.data();
      size_t window = got.size();
      for (size_t n = 4; n + kBlockTrailerSize <= window; ++n) {
        uint8_t type = static_cast<uint8_t>(base[n]);
        if (type > kZstdCompression) continue;
        if (type == kNoCompression) {
          uint32_t num_restarts = DecodeFixed32(base + n - 4);
          if (static_cast<uint64_t>(1 + num_restarts) * 4 > n) continue;
          uint32_t restart_array =
              static_cast<uint32_t>(n - (1 + num_restarts) * 4);
          bool sane = true;
          uint32_t previous_offset = 0;
          for (uint32_t i = 0; i < num_restarts; ++i) {
            uint32_t offset =
                DecodeFixed32(base + restart_array + 4 * i);
            // Restart offsets point at entry starts inside the region before
            // the restart array.  An empty block has restart_array == 0 and a
            // single synthetic restart point at offset 0.
            if (offset > restart_array || (i > 0 && offset < previous_offset)) {
              sane = false;
              break;
            }
            previous_offset = offset;
          }
          if (!sane) continue;
        }
        uint32_t stored_crc = crc32c::Unmask(DecodeFixed32(base + n + 1));
        uint32_t actual_crc = crc32c::Value(base, n + 1);
        if (stored_crc != actual_crc) continue;
        *block_size = n;
        *block_type = type;
        return true;
      }
      if (static_cast<uint64_t>(want) >= file_size - pos) {
        return false;  // The whole remainder was scanned.
      }
    }
    // Extremely large blocks (> 1 MiB): scan the remaining region directly.
    uint64_t remaining = file_size - pos;
    std::string buf(static_cast<size_t>(remaining), '\0');
    Slice got;
    if (!file->Read(pos, static_cast<size_t>(remaining), &got, &buf[0]).ok()) {
      return false;
    }
    const char* base = got.data();
    size_t window = got.size();
    for (size_t n = 4; n + kBlockTrailerSize <= window; ++n) {
      uint8_t type = static_cast<uint8_t>(base[n]);
      if (type > kZstdCompression) continue;
      uint32_t stored_crc = crc32c::Unmask(DecodeFixed32(base + n + 1));
      if (crc32c::Value(base, n + 1) != stored_crc) continue;
      *block_size = n;
      *block_type = type;
      return true;
    }
    return false;
  }

  // Write the rebuilt table at `copy`, verify it, archive the original and
  // rename the replacement over the original table number path.  On success
  // publishes TableInfo into tables_ for the descriptor.
  bool InstallRebuiltTable(uint64_t number, const std::string& src,
                           const std::string& copy, uint64_t new_size,
                           const IndexScanStats& meta, RepairTableReport* tr) {
    ArchiveFile(src);
    std::string orig = TableFileName(dbname_, number);
    Status s = env_->RenameFile(copy, orig);
    if (!s.ok()) {
      env_->RemoveFile(copy);
      tr->first_corruption = MakeCorruption(src, tr->first_corruption.offset,
                                            tr->file_size, kRepairCorruptIo,
                                            "rename rebuilt table: " +
                                                s.ToString());
      Log(options_.info_log, "Table #%llu: install failed: %s",
          (unsigned long long)number, s.ToString().c_str());
      return false;
    }

    TableInfo t;
    t.meta.number = number;
    t.meta.file_size = new_size;
    t.meta.smallest = meta.smallest;
    t.meta.largest = meta.largest;
    t.max_sequence = meta.max_sequence;
    tables_.push_back(t);

    tr->file_size = new_size;
    Log(options_.info_log, "Table #%llu: %llu entries repaired into %s",
        (unsigned long long)number,
        (unsigned long long)tr->recovered_records, orig.c_str());
    return true;
  }

  Status WriteDescriptor() {
    std::string tmp = TempFileName(dbname_, 1);
    WritableFile* file;
    Status status = env_->NewWritableFile(tmp, &file);
    if (!status.ok()) {
      return status;
    }

    SequenceNumber max_sequence = 0;
    for (size_t i = 0; i < tables_.size(); i++) {
      if (max_sequence < tables_[i].max_sequence) {
        max_sequence = tables_[i].max_sequence;
      }
    }

    edit_.SetComparatorName(icmp_.user_comparator()->Name());
    edit_.SetLogNumber(0);
    edit_.SetNextFile(next_file_number_);
    edit_.SetLastSequence(max_sequence);

    for (size_t i = 0; i < tables_.size(); i++) {
      // TODO(opt): separate out into multiple levels
      const TableInfo& t = tables_[i];
      edit_.AddFile(0, t.meta.number, t.meta.file_size, t.meta.smallest,
                    t.meta.largest);
    }

    {
      log::Writer log(file);
      std::string record;
      edit_.EncodeTo(&record);
      status = log.AddRecord(record);
    }
    if (status.ok()) {
      status = file->Close();
    }
    delete file;
    file = nullptr;

    if (!status.ok()) {
      env_->RemoveFile(tmp);
    } else {
      // Discard older manifests
      for (size_t i = 0; i < manifests_.size(); i++) {
        ArchiveFile(dbname_ + "/" + manifests_[i]);
      }

      // Install new manifest
      status = env_->RenameFile(tmp, DescriptorFileName(dbname_, 1));
      if (status.ok()) {
        status = SetCurrentFile(env_, dbname_, 1);
      } else {
        env_->RemoveFile(tmp);
      }
    }
    return status;
  }

  void FinalizeReport(Status descriptor_status) {
    RepairReport& report = *report_;
    std::sort(report.tables.begin(), report.tables.end(),
              [](const RepairTableReport& a, const RepairTableReport& b) {
                return a.number < b.number;
              });

    uint64_t recovered = 0;
    uint64_t lost = 0;
    uint64_t bytes = 0;
    uint64_t healthy = 0;
    uint64_t rebuilt = 0;
    uint64_t unrecoverable = 0;
    for (const RepairTableReport& t : report.tables) {
      recovered += t.recovered_records;
      lost += t.lost_records;
      if (t.healthy) {
        healthy++;
      } else if (t.rebuilt) {
        rebuilt++;
      } else {
        unrecoverable++;
      }
    }
    for (const TableInfo& t : tables_) {
      bytes += t.meta.file_size;
    }
    report.tables_total = static_cast<uint64_t>(report.tables.size());
    report.tables_healthy = healthy;
    report.tables_rebuilt = rebuilt;
    report.tables_unrecoverable = unrecoverable;
    report.recovered_records = recovered;
    report.lost_records = lost;
    report.recovered_bytes = bytes;
    report.reopenable = descriptor_status.ok();
    report.ok = !hard_failure_ && descriptor_status.ok();

    // First corruption in ascending table-number order (the order repair
    // processes files), then log corruption if no table had any.
    for (const RepairTableReport& t : report.tables) {
      if (!t.first_corruption.kind.empty()) {
        report.first_corruption = t.first_corruption;
        break;
      }
    }
    if (report.first_corruption.kind.empty() &&
        !log_first_corruption_.kind.empty()) {
      report.first_corruption = log_first_corruption_;
    }
  }

  void ArchiveFile(const std::string& fname) {
    // Move into another directory.  E.g., for
    //    dir/foo
    // rename to
    //    dir/lost/foo
    const char* slash = strrchr(fname.c_str(), '/');
    std::string new_dir;
    if (slash != nullptr) {
      new_dir.assign(fname.data(), slash - fname.data());
    }
    new_dir.append("/lost");
    env_->CreateDir(new_dir);  // Ignore error
    std::string new_file = new_dir;
    new_file.append("/");
    new_file.append((slash == nullptr) ? fname.c_str() : slash + 1);
    Status s = env_->RenameFile(fname, new_file);
    Log(options_.info_log, "Archiving %s: %s\n", fname.c_str(),
        s.ToString().c_str());
  }

  const std::string dbname_;
  Env* const env_;
  InternalKeyComparator const icmp_;
  InternalFilterPolicy const ipolicy_;
  const Options options_;
  bool owns_info_log_;
  bool owns_cache_;
  TableCache* table_cache_;
  VersionEdit edit_;

  std::vector<std::string> manifests_;
  std::vector<uint64_t> table_numbers_;
  std::vector<uint64_t> logs_;
  std::vector<TableInfo> tables_;
  uint64_t next_file_number_;
  uint64_t files_found_ = 0;

  RepairReport* const report_;
  RepairReport owned_report_;
  bool hard_failure_ = false;
  RepairCorruption log_first_corruption_;
};

}  // namespace

std::string RepairReport::Summary() const {
  std::string out;
  out += "recovered_records=" + std::to_string(recovered_records);
  out += " lost_records=" + std::to_string(lost_records);
  out += " tables=" + std::to_string(tables_total);
  out += " (healthy=" + std::to_string(tables_healthy);
  out += ", rebuilt=" + std::to_string(tables_rebuilt);
  out += ", unrecoverable=" + std::to_string(tables_unrecoverable) + ")";
  out += " missing_table_references=" +
         std::to_string(lost_table_references);
  out += " recovered_bytes=" + std::to_string(recovered_bytes);
  if (!first_corruption.kind.empty()) {
    out += " first_corruption=";
    if (!first_corruption.file.empty()) {
      out += BaseName(first_corruption.file);
      out += "@";
    }
    out += std::to_string(first_corruption.offset);
    out += " " + first_corruption.kind;
    if (!first_corruption.reason.empty()) {
      out += " (" + first_corruption.reason + ")";
    }
  } else {
    out += " first_corruption=none";
  }
  out += ok ? " result=ok" : " result=unrecoverable";
  return out;
}

Status RepairDB(const std::string& dbname, const Options& options) {
  return RepairDB(dbname, options, nullptr);
}

Status RepairDB(const std::string& dbname, const Options& options,
                RepairReport* report) {
  Repairer repairer(dbname, options, report);
  return repairer.Run();
}

}  // namespace leveldb
