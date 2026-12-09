// Copyright (c) 2026 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

// Regression tests for the observable semantics of RepairDB:
//  - exact recovered/lost record counts and the first bad offset/reason,
//  - tail truncation / checksum mismatch / missing table references,
//  - repeated open and a second repair,
//  - byte-for-byte preservation of a healthy table.

#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "db/db_impl.h"
#include "db/filename.h"
#include "gtest/gtest.h"
#include "leveldb/db.h"
#include "leveldb/env.h"
#include "leveldb/options.h"
#include "leveldb/slice.h"
#include "leveldb/write_batch.h"
#include "table/format.h"
#include "util/random.h"
#include "util/testutil.h"

namespace leveldb {
namespace {

uint64_t g_counter = 0;

std::string TempDbPath(const std::string& tag) {
  return testing::TempDir() + "leveldb_repair_report_" + tag + "_" +
         std::to_string(static_cast<unsigned long long>(++g_counter));
}

std::string Key(int i) {
  char buf[64];
  std::snprintf(buf, sizeof(buf), "key_%012d", i);
  return std::string(buf);
}

std::string Value(int i, int value_size) {
  std::string v;
  v.resize(static_cast<size_t>(value_size));
  for (int j = 0; j < value_size; j++) {
    v[j] = static_cast<char>('A' + ((i + j * 7) % 26));
  }
  return v;
}

struct Fixture {
  std::string path;
  int n;
  int value_size;
  Options options;
};

// Build a deterministic database whose data lands in one large table.
Fixture BuildFixture(const std::string& tag, int n, int value_size,
                     int block_size = 4096) {
  Fixture f;
  f.path = TempDbPath(tag);
  f.n = n;
  f.value_size = value_size;
  f.options.create_if_missing = true;
  f.options.compression = kNoCompression;
  f.options.block_size = block_size;
  f.options.max_file_size = 1ULL << 30;

  DB* db = nullptr;
  Status open_status = DB::Open(f.options, f.path, &db);
  if (!open_status.ok()) {
    ADD_FAILURE() << "Open failed: " << open_status.ToString();
    return f;
  }
  for (int i = 0; i < n; i++) {
    Status put_status = db->Put(WriteOptions(), Key(i), Value(i, value_size));
    if (!put_status.ok()) {
      ADD_FAILURE() << "Put " << i << " failed: " << put_status.ToString();
      break;
    }
  }
  DBImpl* impl = reinterpret_cast<DBImpl*>(db);
  impl->TEST_CompactMemTable();
  db->CompactRange(nullptr, nullptr);
  delete db;
  return f;
}

// Return the path and size of the largest .ldb/.sst table in the db dir.
std::string LargestTable(const std::string& dbpath, uint64_t* size,
                         uint64_t* number) {
  Env* env = Env::Default();
  std::vector<std::string> files;
  EXPECT_LEVELDB_OK(env->GetChildren(dbpath, &files));
  std::string best;
  uint64_t best_size = 0, best_number = 0;
  for (const std::string& name : files) {
    uint64_t num;
    FileType type;
    if (!ParseFileName(name, &num, &type) || type != kTableFile) continue;
    std::string path = dbpath + "/" + name;
    uint64_t sz = 0;
    if (env->GetFileSize(path, &sz).ok() && sz > best_size) {
      best_size = sz;
      best = path;
      best_number = num;
    }
  }
  if (size != nullptr) *size = best_size;
  if (number != nullptr) *number = best_number;
  return best;
}

// Rewrite the largest table with its first `new_size` bytes (tail truncation).
void TruncateLargestTable(const Fixture& f, uint64_t new_size) {
  uint64_t old_size;
  std::string table = LargestTable(f.path, &old_size, nullptr);
  ASSERT_FALSE(table.empty());
  ASSERT_LE(new_size, old_size);
  std::string contents;
  ASSERT_LEVELDB_OK(ReadFileToString(Env::Default(), table, &contents));
  contents.resize(static_cast<size_t>(new_size));
  ASSERT_LEVELDB_OK(WriteStringToFile(Env::Default(), contents, table));
}

// Flip one byte at `offset` in the largest table.
void FlipLargestTableByte(const Fixture& f, uint64_t offset, int bytes) {
  std::string table = LargestTable(f.path, nullptr, nullptr);
  ASSERT_FALSE(table.empty());
  std::string contents;
  ASSERT_LEVELDB_OK(ReadFileToString(Env::Default(), table, &contents));
  for (int i = 0; i < bytes; i++) {
    uint64_t pos = offset + static_cast<uint64_t>(i);
    ASSERT_LT(pos, contents.size());
    contents[static_cast<size_t>(pos)] ^= static_cast<char>(0x80);
  }
  ASSERT_LEVELDB_OK(WriteStringToFile(Env::Default(), contents, table));
}

int CountKeys(const std::string& dbpath) {
  Options opts;
  opts.create_if_missing = false;
  DB* db = nullptr;
  Status s = DB::Open(opts, dbpath, &db);
  if (!s.ok()) return -1;
  Iterator* it = db->NewIterator(ReadOptions());
  int count = 0;
  for (it->SeekToFirst(); it->Valid(); it->Next()) count++;
  bool iter_ok = it->status().ok();
  delete it;
  delete db;
  return iter_ok ? count : -2;
}

// Verify that the reopened database contains exactly `indices` (in iteration
// order) and that each value matches the deterministic fixture value.
void VerifyKeyValues(const std::string& dbpath,
                     const std::vector<int>& indices, int value_size) {
  Options opts;
  opts.create_if_missing = false;
  DB* db = nullptr;
  ASSERT_LEVELDB_OK(DB::Open(opts, dbpath, &db));
  Iterator* it = db->NewIterator(ReadOptions());
  int seen = 0;
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    ASSERT_LT(seen, static_cast<int>(indices.size()));
    int expected_index = indices[seen];
    EXPECT_EQ(Key(expected_index), it->key().ToString());
    EXPECT_EQ(Value(expected_index, value_size), it->value().ToString());
    seen++;
  }
  ASSERT_LEVELDB_OK(it->status());
  delete it;
  delete db;
  EXPECT_EQ(static_cast<int>(indices.size()), seen);
}

// Verify the deterministic prefix keys 0..expected-1.
void VerifyPrefix(const std::string& dbpath, int expected, int value_size) {
  std::vector<int> indices;
  indices.reserve(expected);
  for (int i = 0; i < expected; i++) indices.push_back(i);
  VerifyKeyValues(dbpath, indices, value_size);
}

Options RepairOptions() {
  Options opts;
  opts.create_if_missing = false;
  opts.compression = kNoCompression;
  return opts;
}

TEST(RepairReportTest, HealthyDatabaseIsUntouchedAndReportedClean) {
  Fixture f = BuildFixture("healthy", 200, 128);
  uint64_t table_size;
  std::string table = LargestTable(f.path, &table_size, nullptr);
  ASSERT_FALSE(table.empty());
  std::string before;
  ASSERT_LEVELDB_OK(ReadFileToString(Env::Default(), table, &before));

  RepairReport report;
  Status s = RepairDB(f.path, RepairOptions(), &report);
  ASSERT_LEVELDB_OK(s);

  EXPECT_TRUE(report.ok);
  EXPECT_TRUE(report.reopenable);
  EXPECT_EQ(1u, report.tables_total);
  EXPECT_EQ(1u, report.tables_healthy);
  EXPECT_EQ(0u, report.tables_rebuilt);
  EXPECT_EQ(200u, report.recovered_records);
  EXPECT_EQ(0u, report.lost_records);
  EXPECT_TRUE(report.first_corruption.kind.empty());
  EXPECT_EQ(200, CountKeys(f.path));

  // A healthy table must not be rewritten: byte-for-byte identical.
  std::string after;
  ASSERT_LEVELDB_OK(ReadFileToString(Env::Default(), table, &after));
  EXPECT_EQ(before, after);

  VerifyPrefix(f.path, 200, f.value_size);
  DestroyDB(f.path, Options());
}

TEST(RepairReportTest, TruncatedFooterOnlyRecoversEverything) {
  Fixture f = BuildFixture("footer", 300, 200);
  uint64_t old_size;
  std::string table = LargestTable(f.path, &old_size, nullptr);
  ASSERT_FALSE(table.empty());

  // Remove exactly the 48-byte footer.  Every data block and the meta/index
  // blocks are still present; the raw salvage walk must recover all records.
  uint64_t new_size = old_size - Footer::kEncodedLength;
  TruncateLargestTable(f, new_size);

  RepairReport report;
  Status s = RepairDB(f.path, RepairOptions(), &report);
  ASSERT_LEVELDB_OK(s);
  EXPECT_TRUE(report.ok);
  EXPECT_EQ(300u, report.recovered_records);
  EXPECT_EQ(0u, report.lost_records);
  EXPECT_EQ(1u, report.tables_rebuilt);
  ASSERT_FALSE(report.first_corruption.kind.empty());
  // The cut removes the footer; the decoder reports the bad magic/truncation
  // at the exact cut point.
  EXPECT_TRUE(report.first_corruption.kind == kRepairCorruptTruncated ||
              report.first_corruption.kind == kRepairCorruptBadFooter);
  EXPECT_EQ(new_size, report.first_corruption.offset);
  EXPECT_FALSE(report.first_corruption.reason.empty());
  ASSERT_EQ(1u, report.tables.size());
  EXPECT_EQ("raw_blocks", report.tables[0].salvage_mode);
  EXPECT_EQ(new_size, report.tables[0].first_corruption.offset);

  EXPECT_EQ(300, CountKeys(f.path));
  VerifyPrefix(f.path, 300, f.value_size);
  DestroyDB(f.path, Options());
}

TEST(RepairReportTest, DeepTailTruncationRecoversPrefixAndReportsOffset) {
  Fixture f = BuildFixture("deeptail", 500, 128, 4096);
  uint64_t old_size;
  LargestTable(f.path, &old_size, nullptr);
  uint64_t cut = 4000;
  uint64_t new_size = old_size - cut;
  TruncateLargestTable(f, new_size);

  RepairReport report;
  Status s = RepairDB(f.path, RepairOptions(), &report);
  // Partial salvage is a successful repair operation; the loss is reported.
  ASSERT_LEVELDB_OK(s);
  EXPECT_GT(report.recovered_records, 0u);
  EXPECT_LE(report.recovered_records, 500u);
  EXPECT_FALSE(report.first_corruption.kind.empty());
  EXPECT_EQ(new_size, report.first_corruption.offset);

  int reopened = CountKeys(f.path);
  ASSERT_GT(reopened, 0);
  EXPECT_EQ(static_cast<uint64_t>(reopened), report.recovered_records);
  // Salvage walks blocks in key order, so the surviving records are the
  // deterministic prefix and every value must still match.
  VerifyPrefix(f.path, reopened, f.value_size);
  DestroyDB(f.path, Options());
}

TEST(RepairReportTest, ChecksumMismatchSkipsBadBlockAndCountsLoss) {
  // Mirror CorruptionTest.TableFileRepair's tight block layout so the first
  // block holds exactly two ~1000-byte records.
  const int n = 100;
  const int value_size = 1000;
  Fixture f = BuildFixture("checksum", n, value_size, 2 * value_size);
  FlipLargestTableByte(f, 100, 1);

  // The caller did not enable paranoid_checks; the report scan still verifies
  // every block and must surface the mismatch.
  Options repair_opts = RepairOptions();
  repair_opts.paranoid_checks = false;
  RepairReport report;
  Status s = RepairDB(f.path, repair_opts, &report);
  ASSERT_LEVELDB_OK(s);
  ASSERT_FALSE(report.first_corruption.kind.empty());
  EXPECT_EQ(kRepairCorruptChecksum, report.first_corruption.kind);
  EXPECT_EQ(1u, report.tables_rebuilt);
  EXPECT_EQ(98u, report.recovered_records);
  EXPECT_EQ(2u, report.lost_records);
  EXPECT_EQ(98, CountKeys(f.path));
  // The corrupted first block held keys 0 and 1; keys 2..99 survive intact.
  std::vector<int> surviving;
  for (int i = 2; i < n; i++) surviving.push_back(i);
  VerifyKeyValues(f.path, surviving, value_size);
  DestroyDB(f.path, Options());

  // The legacy two-argument entry point keeps its best-effort OK contract on
  // a salvageable corruption.
  Fixture g = BuildFixture("checksum_legacy", n, value_size, 2 * value_size);
  FlipLargestTableByte(g, 100, 1);
  ASSERT_LEVELDB_OK(RepairDB(g.path, RepairOptions()));
  EXPECT_EQ(98, CountKeys(g.path));
  DestroyDB(g.path, Options());
}

TEST(RepairReportTest, MissingTableReferenceIsUnrecoverableAndNotSilent) {
  Fixture f = BuildFixture("missing", 200, 128);
  std::string table = LargestTable(f.path, nullptr, nullptr);
  ASSERT_FALSE(table.empty());
  ASSERT_LEVELDB_OK(Env::Default()->RemoveFile(table));

  RepairReport report;
  Status s = RepairDB(f.path, RepairOptions(), &report);
  EXPECT_FALSE(s.ok());
  EXPECT_FALSE(report.ok);
  EXPECT_EQ(1u, report.lost_table_references);
  ASSERT_FALSE(report.first_corruption.kind.empty());
  EXPECT_EQ(kRepairCorruptMissingFile, report.first_corruption.kind);
  // The produced state must still be openable (empty database).
  EXPECT_EQ(0, CountKeys(f.path));
  DestroyDB(f.path, Options());
}

TEST(RepairReportTest, RepeatedOpenAndSecondRepairAreStable) {
  Fixture f = BuildFixture("second", 300, 200);
  uint64_t old_size;
  LargestTable(f.path, &old_size, nullptr);
  TruncateLargestTable(f, old_size - 1000);

  RepairReport first;
  ASSERT_LEVELDB_OK(RepairDB(f.path, RepairOptions(), &first));
  uint64_t recovered = first.recovered_records;
  ASSERT_GT(recovered, 0u);
  ASSERT_EQ(static_cast<int>(recovered), CountKeys(f.path));

  // Close the reopened database implicitly by CountKeys deleting its DB.
  // Second repair on the now-healthy repaired table.
  RepairReport second;
  ASSERT_LEVELDB_OK(RepairDB(f.path, RepairOptions(), &second));
  EXPECT_TRUE(second.ok);
  EXPECT_EQ(1u, second.tables_healthy);
  EXPECT_EQ(0u, second.tables_rebuilt);
  EXPECT_EQ(recovered, second.recovered_records);
  EXPECT_TRUE(second.first_corruption.kind.empty());
  EXPECT_EQ(static_cast<int>(recovered), CountKeys(f.path));
  DestroyDB(f.path, Options());
}

TEST(RepairReportTest, ReportsAreStableAcrossIdenticalCorruptedCopies) {
  auto build_corrupted = [](const std::string& tag) {
    Fixture f = BuildFixture(tag, 400, 160);
    uint64_t old_size;
    LargestTable(f.path, &old_size, nullptr);
    TruncateLargestTable(f, old_size - 2500);
    return f;
  };
  Fixture a = build_corrupted("stable_a");
  Fixture b = build_corrupted("stable_b");

  RepairReport ra, rb;
  ASSERT_LEVELDB_OK(RepairDB(a.path, RepairOptions(), &ra));
  ASSERT_LEVELDB_OK(RepairDB(b.path, RepairOptions(), &rb));
  EXPECT_EQ(ra.recovered_records, rb.recovered_records);
  EXPECT_EQ(ra.lost_records, rb.lost_records);
  EXPECT_EQ(ra.first_corruption.offset, rb.first_corruption.offset);
  EXPECT_EQ(ra.first_corruption.kind, rb.first_corruption.kind);
  EXPECT_EQ(ra.tables.size(), rb.tables.size());
  EXPECT_EQ(ra.tables[0].recovered_records, rb.tables[0].recovered_records);
  EXPECT_EQ(ra.tables[0].first_corruption.offset,
            rb.tables[0].first_corruption.offset);

  EXPECT_EQ(ra.recovered_records,
            static_cast<uint64_t>(CountKeys(a.path)));
  EXPECT_EQ(rb.recovered_records,
            static_cast<uint64_t>(CountKeys(b.path)));
  DestroyDB(a.path, Options());
  DestroyDB(b.path, Options());
}

TEST(RepairReportTest, GarbageTailIsRejectedWithoutProducingUnopenableState) {
  Fixture f = BuildFixture("garbage", 100, 128);
  TruncateLargestTable(f, 16);  // Far shorter than a table footer.

  RepairReport report;
  Status s = RepairDB(f.path, RepairOptions(), &report);
  EXPECT_FALSE(s.ok());
  EXPECT_FALSE(report.ok);
  EXPECT_EQ(0u, report.recovered_records);
  // The repair still installs a valid descriptor; reopening works.
  EXPECT_EQ(0, CountKeys(f.path));
  DestroyDB(f.path, Options());
}

}  // namespace
}  // namespace leveldb

int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
