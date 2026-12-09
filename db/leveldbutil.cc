// Copyright (c) 2012 The LevelDB Authors. All rights reserved.
// Use of this source code is governed by a BSD-style license that can be
// found in the LICENSE file. See the AUTHORS file for names of contributors.

#include <cstdio>
#include <string>

#include "leveldb/db.h"
#include "leveldb/dumpfile.h"
#include "leveldb/env.h"
#include "leveldb/status.h"

namespace leveldb {
namespace {

class StdoutPrinter : public WritableFile {
 public:
  Status Append(const Slice& data) override {
    fwrite(data.data(), 1, data.size(), stdout);
    return Status::OK();
  }
  Status Close() override { return Status::OK(); }
  Status Flush() override { return Status::OK(); }
  Status Sync() override { return Status::OK(); }
};

bool HandleDumpCommand(Env* env, char** files, int num) {
  StdoutPrinter printer;
  bool ok = true;
  for (int i = 0; i < num; i++) {
    Status s = DumpFile(env, files[i], &printer);
    if (!s.ok()) {
      std::fprintf(stderr, "%s\n", s.ToString().c_str());
      ok = false;
    }
  }
  return ok;
}

// Run RepairDB with a RepairReport and print a stable, line-oriented report
// that scripts and callers can parse without linking the library.
bool HandleRepairReportCommand(const std::string& dbname) {
  Options options;
  options.create_if_missing = false;
  RepairReport report;
  Status s = RepairDB(dbname, options, &report);

  std::printf("repair_status=%s\n", s.ToString().c_str());
  std::printf("report_ok=%d\n", report.ok ? 1 : 0);
  std::printf("reopenable=%d\n", report.reopenable ? 1 : 0);
  std::printf("files_scanned=%llu\n",
              static_cast<unsigned long long>(report.files_scanned));
  std::printf("tables_total=%llu\n",
              static_cast<unsigned long long>(report.tables_total));
  std::printf("tables_healthy=%llu\n",
              static_cast<unsigned long long>(report.tables_healthy));
  std::printf("tables_rebuilt=%llu\n",
              static_cast<unsigned long long>(report.tables_rebuilt));
  std::printf("tables_unrecoverable=%llu\n",
              static_cast<unsigned long long>(report.tables_unrecoverable));
  std::printf("logs_converted=%llu\n",
              static_cast<unsigned long long>(report.logs_converted));
  std::printf("recovered_records=%llu\n",
              static_cast<unsigned long long>(report.recovered_records));
  std::printf("lost_records=%llu\n",
              static_cast<unsigned long long>(report.lost_records));
  std::printf("lost_table_references=%llu\n",
              static_cast<unsigned long long>(report.lost_table_references));
  std::printf("recovered_bytes=%llu\n",
              static_cast<unsigned long long>(report.recovered_bytes));
  std::printf("first_corruption_file=%s\n", report.first_corruption.file.c_str());
  std::printf("first_corruption_offset=%llu\n",
              static_cast<unsigned long long>(report.first_corruption.offset));
  std::printf("first_corruption_size=%llu\n",
              static_cast<unsigned long long>(report.first_corruption.file_size));
  std::printf("first_corruption_kind=%s\n",
              report.first_corruption.kind.c_str());
  std::printf("first_corruption_reason=%s\n",
              report.first_corruption.reason.c_str());
  for (const RepairTableReport& t : report.tables) {
    std::printf(
        "table number=%llu name=%s size=%llu recovered=%llu lost=%llu "
        "healthy=%d rebuilt=%d mode=%s first_kind=%s first_offset=%llu\n",
        static_cast<unsigned long long>(t.number), t.file_name.c_str(),
        static_cast<unsigned long long>(t.file_size),
        static_cast<unsigned long long>(t.recovered_records),
        static_cast<unsigned long long>(t.lost_records), t.healthy ? 1 : 0,
        t.rebuilt ? 1 : 0, t.salvage_mode.c_str(),
        t.first_corruption.kind.c_str(),
        static_cast<unsigned long long>(t.first_corruption.offset));
  }
  std::printf("summary=%s\n", report.Summary().c_str());
  return s.ok();
}

}  // namespace
}  // namespace leveldb

static void Usage() {
  std::fprintf(
      stderr,
      "Usage: leveldbutil command...\n"
      "   dump files...         -- dump contents of specified files\n"
      "   repair-report <db>    -- repair a database and print the report\n");
}

int main(int argc, char** argv) {
  leveldb::Env* env = leveldb::Env::Default();
  bool ok = true;
  if (argc < 2) {
    Usage();
    ok = false;
  } else {
    std::string command = argv[1];
    if (command == "dump") {
      ok = leveldb::HandleDumpCommand(env, argv + 2, argc - 2);
    } else if (command == "repair-report") {
      if (argc < 3) {
        Usage();
        ok = false;
      } else {
        ok = leveldb::HandleRepairReportCommand(argv[2]);
      }
    } else {
      Usage();
      ok = false;
    }
  }
  return (ok ? 0 : 1);
}
