// kvdrv.cc: a statement driver for LevelDB and RocksDB, run by collider/adapters/kv.py (build.sh builds
// it). One process runs one program: statements are read from stdin,
// one per line; each prints one answer line ("OK\t<col>\t<col>..." or "ERR\t<message>") and a marker
// line. The first ERR ends the program. A crash of the library kills this process; the adapter
// records that as an observation.
//
//   kvdrv DBDIR [--aslimit-gb=N]
//
// Data is generated from its size here and never sent as text:
//   c:<n>   n bytes 'a'                    r:<n>   n bytes of a fixed xorshift stream
//   t:<s>   the text s                     i:<n>   8 bytes, n big-endian
//   lo      "\x00"                         hi      "\xff\xff\xff\xff"
// A size above CAP is refused with ERR (the checks read that as a rejection).
//
// Statements:
//   version
//   open [model] [compression=none|snappy|zlib] [opt.<field>=<n>]   (model: a std::map instead of the library)
//   put key=<spec> value=<spec>
//   batch count=<n>                 one WriteBatch of n entries (key i:<j>, value "v")
//   load count=<n> size=<bytes>     n records of <bytes> bytes, a fixed workload
//   flush      RocksDB: Flush().  LevelDB: CompactRange(nullptr, nullptr), its only public way to write the
//              memory table to a table file
//   compact    RocksDB: CompactRange with bottommost_level_compaction = kForce.  LevelDB: CompactRange
//   reopen     close and open again with the same options
//   read key=<spec>   Get, then a scan of the whole store:
//                     <len>|'NotFound'  '<crc>'|NULL  <entries>  <key bytes>  <value bytes>  '<crc of all>'
//   gen value=<spec>  <len> '<crc>' of the generated data (no store)
//   effect            <bytes of table files> <table files> <entries> '<crc of all>'
//   optlist db|cf|bbto     RocksDB: the option string of default options (database, column family,
//                          block-based table)
//   optset SCOPE <assignment>    RocksDB: parse the assignment onto default options, print the option string
//   optopen SCOPE <assignment>   RocksDB: the same, then open a store with them and print its options
#include <dirent.h>
#include <nmmintrin.h>
#include <sys/resource.h>
#include <sys/stat.h>

#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <limits>
#include <map>
#include <memory>
#include <new>
#include <sstream>
#include <string>
#include <vector>

#ifdef KV_ROCKSDB
#include "rocksdb/convenience.h"
#include "rocksdb/db.h"
#include "rocksdb/options.h"
#include "rocksdb/table.h"
#include "rocksdb/version.h"
#include "rocksdb/write_batch.h"
namespace kv = ROCKSDB_NAMESPACE;
#else
#include "leveldb/db.h"
#include "leveldb/options.h"
#include "leveldb/write_batch.h"
namespace kv = leveldb;
#endif

static const uint64_t CAP = (1ULL << 33) + (1ULL << 20);
static const char* MARK = "@@WBT@@";

static kv::DB* db = nullptr;
static bool model = false;
static std::map<std::string, std::string> M;
static kv::Options opts;
static std::string dbdir;

static kv::Status open_db(const kv::Options& o) {
#ifdef KV_ROCKSDB
  std::unique_ptr<kv::DB> p;
  kv::Status s = kv::DB::Open(o, dbdir, &p);
  db = p.release();
  return s;
#else
  return kv::DB::Open(o, dbdir, &db);
#endif
}

static void answer(const std::string& line) {
  fputs(line.c_str(), stdout);
  fputc('\n', stdout);
  puts(MARK);
  fflush(stdout);
}
static void ok(const std::string& cols = "") { answer(cols.empty() ? "OK" : "OK\t" + cols); }
[[noreturn]] static void fail(const std::string& msg) {
  std::string m = msg;
  for (auto& ch : m)
    if (ch == '\n' || ch == '\t') ch = ' ';
  answer("ERR\t" + m);
  if (db) {
    delete db;
    db = nullptr;
  }
  exit(0);
}
static std::string q(const std::string& s) {
  std::string o = "'";
  for (char ch : s) {
    if (ch == '\'') o += "''";
    else if (ch == '\n' || ch == '\t') o += ' ';
    else o += ch;
  }
  return o + "'";
}

static uint32_t crc(uint32_t c, const char* p, size_t n) {
  uint64_t c64 = c;
  while (n >= 8) {
    uint64_t w;
    memcpy(&w, p, 8);
    c64 = _mm_crc32_u64(c64, w);
    p += 8;
    n -= 8;
  }
  c = static_cast<uint32_t>(c64);
  while (n--) c = _mm_crc32_u8(c, static_cast<unsigned char>(*p++));
  return c;
}
static std::string hex(uint32_t c) {
  char b[16];
  snprintf(b, sizeof b, "%08x", c);
  return b;
}

// a size: decimal digits only, at most 2^64 - 1
static bool parse_u64(const std::string& s, uint64_t* out) {
  if (s.empty() || s.size() > 20) return false;
  uint64_t v = 0;
  for (char ch : s) {
    if (ch < '0' || ch > '9') return false;
    uint64_t d = static_cast<uint64_t>(ch - '0');
    if (v > (std::numeric_limits<uint64_t>::max() - d) / 10) return false;
    v = v * 10 + d;
  }
  *out = v;
  return true;
}

static void gen(const std::string& spec, std::string* out) {
  if (spec == "lo") {
    out->assign(1, '\0');
    return;
  }
  if (spec == "hi") {
    out->assign(4, '\xff');
    return;
  }
  if (spec.size() < 2 || spec[1] != ':') fail("harness: bad data spec " + spec);
  char kind = spec[0];
  std::string arg = spec.substr(2);
  if (kind == 't') {
    *out = arg;
    return;
  }
  uint64_t n;
  if (!parse_u64(arg, &n)) fail("harness: not a size: " + arg);
  if (kind == 'i') {
    out->resize(8);
    for (int i = 0; i < 8; i++) (*out)[i] = static_cast<char>((n >> (56 - 8 * i)) & 0xff);
    return;
  }
  if (n > CAP) fail("harness: size above the cap of 2^33 + 2^20 bytes");
  try {
    if (kind == 'c') {
      out->assign(n, 'a');
    } else if (kind == 'r') {
      out->resize(n);
      uint64_t x = 0x9E3779B97F4A7C15ULL;
      char* p = &(*out)[0];
      size_t i = 0;
      for (; i + 8 <= n; i += 8) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        memcpy(p + i, &x, 8);
      }
      for (; i < n; i++) {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        p[i] = static_cast<char>(x & 0xff);
      }
    } else {
      fail("harness: bad data spec " + spec);
    }
  } catch (const std::bad_alloc&) {
    fail("harness: out of memory generating " + spec);
  } catch (const std::length_error&) {
    fail("harness: out of memory generating " + spec);
  }
}

static std::map<std::string, std::string> kvargs(const std::vector<std::string>& tok) {
  std::map<std::string, std::string> a;
  for (size_t i = 1; i < tok.size(); i++) {
    size_t e = tok[i].find('=');
    if (e == std::string::npos) a[tok[i]] = "";
    else a[tok[i].substr(0, e)] = tok[i].substr(e + 1);
  }
  return a;
}

// a field of a C++ type: the value must fit the type, or the harness refuses it (the compiler's type is
// the limit there, not the library)
template <typename T>
static T fit(const std::string& s, const char* field) {
  bool neg = !s.empty() && s[0] == '-';
  uint64_t mag;
  if (!parse_u64(neg ? s.substr(1) : s, &mag)) fail(std::string("harness: not an integer for ") + field);
  if (neg) {
    if (!std::numeric_limits<T>::is_signed) fail(std::string("harness: negative value for unsigned field ") + field);
    uint64_t lim = static_cast<uint64_t>(-(static_cast<int64_t>(std::numeric_limits<T>::min()) + 1)) + 1;
    if (mag > lim) fail(std::string("harness: does not fit the type of ") + field);
    return static_cast<T>(-static_cast<int64_t>(mag - 1) - 1);
  }
  if (mag > static_cast<uint64_t>(std::numeric_limits<T>::max())) fail(std::string("harness: does not fit the type of ") + field);
  return static_cast<T>(mag);
}

static void do_open(const std::map<std::string, std::string>& a) {
  opts = kv::Options();
  opts.create_if_missing = true;
  model = a.count("model") > 0;
  for (const auto& kvp : a) {
    const std::string& k = kvp.first;
    const std::string& v = kvp.second;
    if (k == "model") continue;
    if (k == "compression") {
      if (v == "none") opts.compression = kv::kNoCompression;
      else if (v == "snappy") opts.compression = kv::kSnappyCompression;
#ifdef KV_ROCKSDB
      else if (v == "zlib") opts.compression = kv::kZlibCompression;
#endif
      else fail("harness: compression " + v);
      continue;
    }
#ifndef KV_ROCKSDB
    if (k == "opt.write_buffer_size") opts.write_buffer_size = fit<size_t>(v, "write_buffer_size");
    else if (k == "opt.max_open_files") opts.max_open_files = fit<int>(v, "max_open_files");
    else if (k == "opt.block_size") opts.block_size = fit<size_t>(v, "block_size");
    else if (k == "opt.block_restart_interval") opts.block_restart_interval = fit<int>(v, "block_restart_interval");
    else if (k == "opt.max_file_size") opts.max_file_size = fit<size_t>(v, "max_file_size");
    else if (k == "opt.zstd_compression_level") opts.zstd_compression_level = fit<int>(v, "zstd_compression_level");
    else
#endif
      fail("harness: open argument " + k);
  }
  if (model) return;
  kv::Status s = open_db(opts);
  if (!s.ok()) fail("open: " + s.ToString());
}

static void need_store() {
  if (!model && !db) fail("harness: no store open");
}

static void do_put(const std::map<std::string, std::string>& a) {
  need_store();
  std::string k, v;
  gen(a.at("key"), &k);
  gen(a.at("value"), &v);
  if (model) {
    M[k] = std::move(v);
    return;
  }
  kv::Status s = db->Put(kv::WriteOptions(), k, v);
  if (!s.ok()) fail("put: " + s.ToString());
}

static void do_batch(const std::map<std::string, std::string>& a) {
  need_store();
  uint64_t n;
  if (!parse_u64(a.at("count"), &n)) fail("harness: not a count: " + a.at("count"));
  if (n > CAP / 13) fail("harness: a batch of that many entries is above the cap of 2^33 + 2^20 bytes");
  char kb[8];
  if (model) {
    for (uint64_t i = 0; i < n; i++) {
      for (int j = 0; j < 8; j++) kb[j] = static_cast<char>((i >> (56 - 8 * j)) & 0xff);
      M[std::string(kb, 8)] = "v";
    }
    return;
  }
  kv::WriteBatch b;
  for (uint64_t i = 0; i < n; i++) {
    for (int j = 0; j < 8; j++) kb[j] = static_cast<char>((i >> (56 - 8 * j)) & 0xff);
    b.Put(kv::Slice(kb, 8), kv::Slice("v", 1));
  }
  kv::Status s = db->Write(kv::WriteOptions(), &b);
  if (!s.ok()) fail("write: " + s.ToString());
}

static void do_load(const std::map<std::string, std::string>& a) {
  need_store();
  uint64_t n, size;
  if (!parse_u64(a.at("count"), &n) || !parse_u64(a.at("size"), &size) || n > 1000000 || size > (1 << 20))
    fail("harness: load arguments");
  std::string v(size, 'x');
  uint64_t x = 88172645463325252ULL;
  for (uint64_t i = 0; i < n; i++) {
    char kb[32];
    snprintf(kb, sizeof kb, "key%010" PRIu64, i);
    for (size_t j = 0; j + 8 <= size; j += 16) {   // half of every 16 bytes random: compressible about 2:1
      x ^= x << 13;
      x ^= x >> 7;
      x ^= x << 17;
      memcpy(&v[j], &x, 8);
    }
    if (model) {
      M[kb] = v;
    } else {
      kv::Status s = db->Put(kv::WriteOptions(), kb, v);
      if (!s.ok()) fail("put: " + s.ToString());
    }
  }
}

static void do_flush(bool compact) {
  need_store();
  if (model) return;
#ifdef KV_ROCKSDB
  kv::Status s;
  if (compact) {
    kv::CompactRangeOptions cro;
    cro.bottommost_level_compaction = kv::BottommostLevelCompaction::kForce;
    s = db->CompactRange(cro, nullptr, nullptr);
  } else {
    s = db->Flush(kv::FlushOptions());
  }
  if (!s.ok()) fail(std::string(compact ? "compact: " : "flush: ") + s.ToString());
#else
  (void)compact;
  db->CompactRange(nullptr, nullptr);
#endif
}

static void do_reopen() {
  need_store();
  if (model) return;
  delete db;
  db = nullptr;
  kv::Status s = open_db(opts);
  if (!s.ok()) fail("reopen: " + s.ToString());
}

struct Scan {
  uint64_t n = 0, kb = 0, vb = 0;
  uint32_t c = 0;
};
static Scan scan() {
  Scan r;
  if (model) {
    for (const auto& e : M) {
      r.n++;
      r.kb += e.first.size();
      r.vb += e.second.size();
      r.c = crc(crc(r.c, e.first.data(), e.first.size()), e.second.data(), e.second.size());
    }
    return r;
  }
  kv::Iterator* it = db->NewIterator(kv::ReadOptions());
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    kv::Slice k = it->key(), v = it->value();
    r.n++;
    r.kb += k.size();
    r.vb += v.size();
    r.c = crc(crc(r.c, k.data(), k.size()), v.data(), v.size());
  }
  kv::Status s = it->status();
  delete it;
  if (!s.ok()) fail("scan: " + s.ToString());
  return r;
}

static void do_read(const std::map<std::string, std::string>& a) {
  need_store();
  std::string col;
  {
    std::string k, v;
    gen(a.at("key"), &k);
    bool found;
    if (model) {
      auto it = M.find(k);
      found = it != M.end();
      if (found) col = std::to_string(it->second.size()) + "\t" + q(hex(crc(0, it->second.data(), it->second.size())));
    } else {
      kv::Status s = db->Get(kv::ReadOptions(), k, &v);
      if (!s.ok() && !s.IsNotFound()) fail("get: " + s.ToString());
      found = s.ok();
      if (found) col = std::to_string(v.size()) + "\t" + q(hex(crc(0, v.data(), v.size())));
    }
    if (!found) col = "'NotFound'\tNULL";
  }
  Scan r = scan();
  ok(col + "\t" + std::to_string(r.n) + "\t" + std::to_string(r.kb) + "\t" + std::to_string(r.vb) + "\t" + q(hex(r.c)));
}

static void do_effect() {
  need_store();
  uint64_t bytes = 0, files = 0;
  if (!model) {
    DIR* d = opendir(dbdir.c_str());
    if (d) {
      while (struct dirent* e = readdir(d)) {
        std::string n = e->d_name;
        size_t dot = n.rfind('.');
        if (dot == std::string::npos) continue;
        std::string ext = n.substr(dot);
        if (ext != ".ldb" && ext != ".sst") continue;
        struct stat st;
        if (stat((dbdir + "/" + n).c_str(), &st) == 0) {
          bytes += static_cast<uint64_t>(st.st_size);
          files++;
        }
      }
      closedir(d);
    }
  }
  Scan r = scan();
  ok(std::to_string(bytes) + "\t" + std::to_string(files) + "\t" + std::to_string(r.n) + "\t" + q(hex(r.c)));
}

#ifdef KV_ROCKSDB
static kv::ConfigOptions cfg() {
  kv::ConfigOptions c;
  c.ignore_unknown_options = false;
  c.input_strings_escaped = true;
  c.delimiter = ";";
  return c;
}
static void do_opt(const std::string& what, const std::string& scope, const std::string& assignment) {
  kv::ConfigOptions c = cfg();
  kv::DBOptions dbo;
  kv::ColumnFamilyOptions cfo;
  kv::BlockBasedTableOptions bbto;
  std::string out;
  kv::Status s;
  if (scope != "db" && scope != "cf" && scope != "bbto") fail("harness: scope " + scope);
  if (what != "optlist") {
    if (scope == "db") s = kv::GetDBOptionsFromString(c, kv::DBOptions(), assignment, &dbo);
    else if (scope == "cf") s = kv::GetColumnFamilyOptionsFromString(c, kv::ColumnFamilyOptions(), assignment, &cfo);
    else s = kv::GetBlockBasedTableOptionsFromString(c, kv::BlockBasedTableOptions(), assignment, &bbto);
    if (!s.ok()) fail("parse: " + s.ToString());
  }
  if (scope == "bbto") cfo.table_factory.reset(kv::NewBlockBasedTableFactory(bbto));
  if (what == "optopen") {
    kv::Options full(dbo, cfo);
    full.create_if_missing = true;
    s = open_db(full);
    if (!s.ok()) fail("open: " + s.ToString());
    dbo = db->GetDBOptions();
    cfo = kv::ColumnFamilyOptions(db->GetOptions());
  }
  if (scope == "db") s = kv::GetStringFromDBOptions(c, dbo, &out);
  else if (scope == "cf") s = kv::GetStringFromColumnFamilyOptions(c, cfo, &out);
  else s = cfo.table_factory->GetOptionString(c, &out);
  if (!s.ok()) fail("serialize: " + s.ToString());
  ok(q(out));
}
#endif

int main(int argc, char** argv) {
  if (argc < 2) {
    fprintf(stderr, "usage: kvdrv DBDIR [--aslimit-gb=N]\n");
    return 2;
  }
  dbdir = argv[1];
  for (int i = 2; i < argc; i++) {
    if (strncmp(argv[i], "--aslimit-gb=", 13) == 0) {
      struct rlimit rl;
      rl.rlim_cur = rl.rlim_max = static_cast<rlim_t>(atoll(argv[i] + 13)) << 30;
      setrlimit(RLIMIT_AS, &rl);
    }
  }
  std::string line;
  while (std::getline(std::cin, line)) {
    if (line.empty()) continue;
    std::vector<std::string> tok;
    {
      std::istringstream is(line);
      std::string t;
      while (is >> t) tok.push_back(t);
    }
    if (tok.empty()) continue;
    const std::string& cmd = tok[0];
    std::map<std::string, std::string> a = kvargs(tok);
    try {
      if (cmd == "version") {
#ifdef KV_ROCKSDB
        ok(q("RocksDB " + std::to_string(ROCKSDB_MAJOR) + "." + std::to_string(ROCKSDB_MINOR) + "." + std::to_string(ROCKSDB_PATCH)));
#else
        ok(q("LevelDB " + std::to_string(kv::kMajorVersion) + "." + std::to_string(kv::kMinorVersion) + " " KV_COMMIT));
#endif
      } else if (cmd == "open") {
        do_open(a);
        ok();
      } else if (cmd == "put") {
        do_put(a);
        ok();
      } else if (cmd == "batch") {
        do_batch(a);
        ok();
      } else if (cmd == "load") {
        do_load(a);
        ok();
      } else if (cmd == "flush") {
        do_flush(false);
        ok();
      } else if (cmd == "compact") {
        do_flush(true);
        ok();
      } else if (cmd == "reopen") {
        do_reopen();
        ok();
      } else if (cmd == "read") {
        do_read(a);
      } else if (cmd == "effect") {
        do_effect();
      } else if (cmd == "gen") {
        std::string v;
        gen(a.at("value"), &v);
        ok(std::to_string(v.size()) + "\t" + q(hex(crc(0, v.data(), v.size()))));
#ifdef KV_ROCKSDB
      } else if (cmd == "optlist" || cmd == "optset" || cmd == "optopen") {
        if (tok.size() < 2) fail("harness: scope missing");
        std::string rest;
        if (tok.size() > 2) {
          size_t p = line.find(tok[1], line.find(cmd) + cmd.size());
          rest = line.substr(p + tok[1].size());
          size_t b = rest.find_first_not_of(' ');
          rest = b == std::string::npos ? "" : rest.substr(b);
        }
        do_opt(cmd, tok[1], rest);
#endif
      } else {
        fail("harness: unknown statement " + cmd);
      }
    } catch (const std::out_of_range&) {
      fail("harness: missing argument in: " + line);
    }
  }
  if (db) delete db;
  return 0;
}
