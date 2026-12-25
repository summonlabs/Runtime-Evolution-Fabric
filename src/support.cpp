#include "ref/support.hpp"

#include <algorithm>
#include <array>
#include <cstdio>
#include <cstring>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <thread>

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#else
#include <cerrno>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace ref {
namespace {

constexpr std::array<std::uint32_t, 256> build_crc_table() noexcept {
  std::array<std::uint32_t, 256> table{};
  for (std::uint32_t i = 0; i < 256; ++i) {
    std::uint32_t value = i;
    for (int bit = 0; bit < 8; ++bit) {
      value = (value & 1u) != 0u ? (value >> 1) ^ 0xEDB88320u : (value >> 1);
    }
    table[i] = value;
  }
  return table;
}

constexpr std::array<std::uint32_t, 256> kCrcTable = build_crc_table();

void write_le(std::vector<std::uint8_t>& out, std::uint64_t value, std::size_t width) {
  for (std::size_t i = 0; i < width; ++i) {
    out.push_back(static_cast<std::uint8_t>((value >> (8 * i)) & 0xFFu));
  }
}

}  // namespace

const char* to_string(ErrorCode code) noexcept {
  switch (code) {
    case ErrorCode::Ok: return "OK";
    case ErrorCode::InvalidArgument: return "INVALID_ARGUMENT";
    case ErrorCode::NotFound: return "NOT_FOUND";
    case ErrorCode::AlreadyExists: return "ALREADY_EXISTS";
    case ErrorCode::LimitExceeded: return "LIMIT_EXCEEDED";
    case ErrorCode::StaleEpoch: return "STALE_EPOCH";
    case ErrorCode::StaleBoot: return "STALE_BOOT";
    case ErrorCode::StaleGeneration: return "STALE_GENERATION";
    case ErrorCode::StaleEvidence: return "STALE_EVIDENCE";
    case ErrorCode::StalePlan: return "STALE_PLAN";
    case ErrorCode::Unauthorized: return "UNAUTHORIZED";
    case ErrorCode::RetiredGeneration: return "RETIRED_GENERATION";
    case ErrorCode::Incompatible: return "INCOMPATIBLE";
    case ErrorCode::Conflict: return "CONFLICT";
    case ErrorCode::Corrupt: return "CORRUPT";
    case ErrorCode::Truncated: return "TRUNCATED";
    case ErrorCode::IntegrityFailure: return "INTEGRITY_FAILURE";
    case ErrorCode::IoFailure: return "IO_FAILURE";
    case ErrorCode::Unsupported: return "UNSUPPORTED";
    case ErrorCode::Busy: return "BUSY";
    case ErrorCode::QueueFull: return "QUEUE_FULL";
    case ErrorCode::Retired: return "RETIRED";
    case ErrorCode::OutcomeUnknown: return "OUTCOME_UNKNOWN";
    case ErrorCode::Internal: return "INTERNAL";
  }
  return "INTERNAL";
}

std::optional<ErrorCode> parse_error_code(std::string_view text) noexcept {
  for (std::uint8_t i = 0; i <= static_cast<std::uint8_t>(ErrorCode::Internal); ++i) {
    const auto code = static_cast<ErrorCode>(i);
    if (text == to_string(code)) return code;
  }
  return std::nullopt;
}

std::string Status::to_string() const {
  std::string out = ref::to_string(code_);
  if (!detail_.empty()) {
    out += ": ";
    out += detail_.view();
  }
  return out;
}

const char* to_string(EvidenceClass value) noexcept {
  switch (value) {
    case EvidenceClass::Unknown: return "UNKNOWN";
    case EvidenceClass::Real: return "REAL";
    case EvidenceClass::Synthetic: return "SYNTHETIC";
    case EvidenceClass::Unsupported: return "UNSUPPORTED";
  }
  return "UNKNOWN";
}

std::optional<EvidenceClass> parse_evidence_class(std::string_view text) noexcept {
  if (text == "REAL") return EvidenceClass::Real;
  if (text == "SYNTHETIC") return EvidenceClass::Synthetic;
  if (text == "UNSUPPORTED") return EvidenceClass::Unsupported;
  if (text == "UNKNOWN") return EvidenceClass::Unknown;
  return std::nullopt;
}

bool checked_add(std::uint64_t a, std::uint64_t b, std::uint64_t& out) noexcept {
  if (b > kGenerationCeiling || a > kGenerationCeiling - b) return false;
  out = a + b;
  return true;
}

bool checked_mul(std::uint64_t a, std::uint64_t b, std::uint64_t& out) noexcept {
  if (a == 0 || b == 0) {
    out = 0;
    return true;
  }
  if (a > kGenerationCeiling / b) return false;
  out = a * b;
  return true;
}

std::uint32_t crc32(std::string_view bytes) noexcept {
  std::uint32_t crc = 0xFFFFFFFFu;
  for (const char c : bytes) {
    crc = kCrcTable[(crc ^ static_cast<std::uint8_t>(c)) & 0xFFu] ^ (crc >> 8);
  }
  return crc ^ 0xFFFFFFFFu;
}

// ---------------------------------------------------------------------------
// ByteWriter
// ---------------------------------------------------------------------------
void ByteWriter::u8(std::uint8_t value) { bytes_.push_back(value); }
void ByteWriter::u16(std::uint16_t value) { write_le(bytes_, value, 2); }
void ByteWriter::u32(std::uint32_t value) { write_le(bytes_, value, 4); }
void ByteWriter::u64(std::uint64_t value) { write_le(bytes_, value, 8); }

void ByteWriter::raw(std::string_view bytes) {
  bytes_.insert(bytes_.end(), bytes.begin(), bytes.end());
}

void ByteWriter::text(std::string_view value, std::size_t max_length) {
  const std::size_t length = value.size() > max_length ? max_length : value.size();
  u32(static_cast<std::uint32_t>(length));
  raw(value.substr(0, length));
}

void ByteWriter::digest(IntegrityDigest value) {
  u64(value.a);
  u64(value.b);
}

void ByteWriter::patch_u32(std::size_t offset, std::uint32_t value) {
  if (offset + 4 > bytes_.size()) return;
  for (std::size_t i = 0; i < 4; ++i) {
    bytes_[offset + i] = static_cast<std::uint8_t>((value >> (8 * i)) & 0xFFu);
  }
}

// ---------------------------------------------------------------------------
// ByteReader
// ---------------------------------------------------------------------------
bool ByteReader::need(std::size_t count) noexcept {
  if (failed_) return false;
  if (static_cast<std::size_t>(end_ - cursor_) < count) {
    failed_ = true;
    return false;
  }
  return true;
}

std::uint8_t ByteReader::u8() noexcept {
  if (!need(1)) return 0;
  return static_cast<std::uint8_t>(*cursor_++);
}

std::uint16_t ByteReader::u16() noexcept {
  if (!need(2)) return 0;
  std::uint16_t value = 0;
  for (int i = 0; i < 2; ++i) {
    value = static_cast<std::uint16_t>(value | (static_cast<std::uint16_t>(static_cast<std::uint8_t>(*cursor_++)) << (8 * i)));
  }
  return value;
}

std::uint32_t ByteReader::u32() noexcept {
  if (!need(4)) return 0;
  std::uint32_t value = 0;
  for (int i = 0; i < 4; ++i) {
    value |= static_cast<std::uint32_t>(static_cast<std::uint8_t>(*cursor_++)) << (8 * i);
  }
  return value;
}

std::uint64_t ByteReader::u64() noexcept {
  if (!need(8)) return 0;
  std::uint64_t value = 0;
  for (int i = 0; i < 8; ++i) {
    value |= static_cast<std::uint64_t>(static_cast<std::uint8_t>(*cursor_++)) << (8 * i);
  }
  return value;
}

bool ByteReader::skip(std::size_t count) noexcept {
  if (!need(count)) return false;
  cursor_ += count;
  return true;
}

std::string_view ByteReader::bytes(std::size_t max_length) noexcept {
  const std::uint32_t length = u32();
  if (failed_) return {};
  if (length > max_length || !need(length)) {
    failed_ = true;
    return {};
  }
  const char* start = cursor_;
  cursor_ += length;
  return {start, length};
}

IntegrityDigest ByteReader::digest() noexcept {
  IntegrityDigest value;
  value.a = u64();
  value.b = u64();
  return value;
}

// ---------------------------------------------------------------------------
// JsonWriter
// ---------------------------------------------------------------------------
void JsonWriter::separate() {
  if (!stack_.empty()) {
    if (pending_key_) {
      pending_key_ = false;
      return;
    }
    if (!first_.back()) out_ += ',';
    first_.back() = false;
    if (stack_.back() == 0) {
      if (pretty_) out_ += '\n';
      indent();
    }
  }
}

void JsonWriter::indent() {
  if (!pretty_) return;
  for (std::size_t i = 0; i < depth_; ++i) out_ += "  ";
}

JsonWriter& JsonWriter::begin_object() {
  separate();
  out_ += '{';
  stack_.push_back(0);
  first_.push_back(true);
  ++depth_;
  return *this;
}

JsonWriter& JsonWriter::end_object() {
  if (stack_.empty() || stack_.back() != 0) {
    well_formed_ = false;
    return *this;
  }
  const bool was_empty = first_.back();
  stack_.pop_back();
  first_.pop_back();
  if (depth_ > 0) --depth_;
  if (!was_empty) {
    if (pretty_) out_ += '\n';
    indent();
  }
  out_ += '}';
  return *this;
}

JsonWriter& JsonWriter::begin_array() {
  separate();
  out_ += '[';
  stack_.push_back(1);
  first_.push_back(true);
  ++depth_;
  return *this;
}

JsonWriter& JsonWriter::end_array() {
  if (stack_.empty() || stack_.back() != 1) {
    well_formed_ = false;
    return *this;
  }
  const bool was_empty = first_.back();
  stack_.pop_back();
  first_.pop_back();
  if (depth_ > 0) --depth_;
  if (!was_empty) {
    if (pretty_) out_ += '\n';
    indent();
  }
  out_ += ']';
  return *this;
}

JsonWriter& JsonWriter::key(std::string_view name) {
  separate();
  out_ += json_escape(name);
  out_ += ": ";
  pending_key_ = true;
  return *this;
}

JsonWriter& JsonWriter::string(std::string_view value) {
  separate();
  out_ += json_escape(value);
  return *this;
}

JsonWriter& JsonWriter::number(std::uint64_t value) {
  separate();
  out_ += std::to_string(value);
  return *this;
}

JsonWriter& JsonWriter::number(std::int64_t value) {
  separate();
  out_ += std::to_string(value);
  return *this;
}

JsonWriter& JsonWriter::boolean(bool value) {
  separate();
  out_ += value ? "true" : "false";
  return *this;
}

JsonWriter& JsonWriter::null() {
  separate();
  out_ += "null";
  return *this;
}

JsonWriter& JsonWriter::field(std::string_view name, std::string_view value) {
  key(name);
  return string(value);
}

JsonWriter& JsonWriter::field(std::string_view name, std::uint64_t value) {
  key(name);
  return number(value);
}

JsonWriter& JsonWriter::field(std::string_view name, std::int64_t value) {
  key(name);
  return number(value);
}

JsonWriter& JsonWriter::field(std::string_view name, bool value) {
  key(name);
  return boolean(value);
}

JsonWriter& JsonWriter::field_json(std::string_view name, const std::string& raw_json) {
  key(name);
  separate();
  out_ += raw_json;
  return *this;
}

JsonWriter& JsonWriter::close_all() {
  while (!stack_.empty()) {
    if (stack_.back() == 0) {
      end_object();
    } else {
      end_array();
    }
  }
  return *this;
}

std::string json_escape(std::string_view value) {
  std::string out;
  out.reserve(value.size() + 2);
  out += '"';
  for (const char c : value) {
    const auto byte = static_cast<unsigned char>(c);
    switch (c) {
      case '"': out += "\\\""; break;
      case '\\': out += "\\\\"; break;
      case '\b': out += "\\b"; break;
      case '\f': out += "\\f"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default:
        if (byte < 0x20u) {
          char buffer[7];
          std::snprintf(buffer, sizeof(buffer), "\\u%04x", static_cast<unsigned>(byte));
          out += buffer;
        } else {
          out += c;
        }
        break;
    }
  }
  out += '"';
  return out;
}

std::uint64_t parse_u64(std::string_view text, bool& ok) noexcept {
  ok = false;
  if (text.empty() || text.size() > 20) return 0;
  std::uint64_t value = 0;
  for (const char c : text) {
    if (c < '0' || c > '9') return 0;
    const std::uint64_t digit = static_cast<std::uint64_t>(c - '0');
    if (value > (kGenerationCeiling - digit) / 10) return 0;
    value = value * 10 + digit;
  }
  ok = true;
  return value;
}

// ---------------------------------------------------------------------------
// Filesystem helpers
// ---------------------------------------------------------------------------
bool file_exists(const std::string& path) noexcept {
  // Only a file that is known to be absent counts as absent. One that cannot be
  // examined may hold state, and state must not be replaced by a fresh start.
  std::error_code error;
  return std::filesystem::status(std::filesystem::path(path), error).type() !=
         std::filesystem::file_type::not_found;
}

std::uint64_t file_size_or_zero(const std::string& path) noexcept {
  std::error_code error;
  const auto size = std::filesystem::file_size(std::filesystem::path(path), error);
  if (error) return 0;
  return static_cast<std::uint64_t>(size);
}

std::string temp_sibling_path(const std::string& path, std::string_view suffix) {
  std::string out = path;
  out += '.';
  out.append(suffix.data(), suffix.size());
  return out;
}

Status read_file_bounded(const std::string& path, std::size_t max_bytes, std::string& out) {
  std::error_code error;
  const auto size = std::filesystem::file_size(std::filesystem::path(path), error);
  if (error) {
    return Status::failure(file_exists(path) ? ErrorCode::IoFailure : ErrorCode::NotFound,
                           "state file is not readable: " + path);
  }
  if (size > max_bytes) {
    return Status::failure(ErrorCode::LimitExceeded, "state file exceeds the configured size bound");
  }
  std::ifstream stream(path, std::ios::binary);
  if (!stream.is_open()) return Status::failure(ErrorCode::IoFailure, "state file could not be opened");
  out.resize(static_cast<std::size_t>(size));
  if (size > 0) {
    stream.read(out.data(), static_cast<std::streamsize>(size));
    if (stream.gcount() != static_cast<std::streamsize>(size)) {
      out.clear();
      return Status::failure(ErrorCode::Truncated, "state file shrank while reading");
    }
  }
  return Status::ok();
}

namespace {

#if defined(_WIN32)
constexpr int kHeldFileAttempts = 20;

// A reader or a virus scanner can hold a file for a moment.
bool is_held_by_another(DWORD error) {
  return error == ERROR_ACCESS_DENIED || error == ERROR_SHARING_VIOLATION || error == ERROR_LOCK_VIOLATION;
}
#endif

// Writes the bytes and forces them to the device before the file is closed, so
// the replacement that follows can never put an empty or a torn file in place.
bool write_file_durably(const std::filesystem::path& path, std::string_view bytes) {
#if defined(_WIN32)
  HANDLE file = INVALID_HANDLE_VALUE;
  for (int attempt = 0; attempt < kHeldFileAttempts; ++attempt) {
    file = CreateFileW(path.c_str(), GENERIC_WRITE, FILE_SHARE_READ, nullptr, CREATE_ALWAYS, FILE_ATTRIBUTE_NORMAL,
                       nullptr);
    if (file != INVALID_HANDLE_VALUE || !is_held_by_another(GetLastError())) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(10 * (attempt + 1)));
  }
  if (file == INVALID_HANDLE_VALUE) return false;
  bool written = true;
  std::size_t offset = 0;
  while (written && offset < bytes.size()) {
    const auto chunk = static_cast<DWORD>(std::min<std::size_t>(bytes.size() - offset, 1u << 24));
    DWORD count = 0;
    written = WriteFile(file, bytes.data() + offset, chunk, &count, nullptr) != 0 && count > 0;
    offset += count;
  }
  written = written && FlushFileBuffers(file) != 0;
  return CloseHandle(file) != 0 && written;
#else
  const int file = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
  if (file < 0) return false;
  bool written = true;
  std::size_t offset = 0;
  while (written && offset < bytes.size()) {
    const ssize_t count = ::write(file, bytes.data() + offset, bytes.size() - offset);
    if (count > 0) {
      offset += static_cast<std::size_t>(count);
    } else if (count == 0 || errno != EINTR) {
      written = false;
    }
  }
  written = written && ::fsync(file) == 0;
  return ::close(file) == 0 && written;
#endif
}

// Atomic replacement. On Windows a file that is held for a moment is tried again
// a bounded number of times before the replacement is reported as a failure. On
// POSIX the new directory entry is made durable.
bool replace_file(const std::filesystem::path& from, const std::filesystem::path& to, std::error_code& error) {
  std::filesystem::rename(from, to, error);
#if defined(_WIN32)
  for (int attempt = 0; attempt < kHeldFileAttempts && error; ++attempt) {
    if (!is_held_by_another(static_cast<DWORD>(error.value()))) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(10 * (attempt + 1)));
    std::filesystem::rename(from, to, error);
  }
  return !error;
#else
  if (error) return false;
  const std::filesystem::path parent = to.has_parent_path() ? to.parent_path() : std::filesystem::path(".");
  const int directory = ::open(parent.c_str(), O_RDONLY | O_CLOEXEC);
  const bool durable = directory >= 0 && ::fsync(directory) == 0;
  if (!durable) error = std::error_code(errno, std::generic_category());
  if (directory >= 0) (void)::close(directory);
  return durable;
#endif
}

}  // namespace

Status write_file_atomic(const std::string& path, std::string_view bytes) {
  if (bytes.size() > limits::kStateFileBytes) {
    return Status::failure(ErrorCode::LimitExceeded, "refusing to write an oversized state file");
  }
  const std::string temp = temp_sibling_path(path, "tmp");
  if (!write_file_durably(std::filesystem::path(temp), bytes)) {
    (void)remove_file_if_exists(temp);
    std::string detail = "temporary state file could not be written: ";
    detail += temp;
    return Status::failure(ErrorCode::IoFailure, detail);
  }
  std::error_code error;
  if (replace_file(std::filesystem::path(temp), std::filesystem::path(path), error)) return Status::ok();
  (void)remove_file_if_exists(temp);
  std::string detail = "atomic replacement of the state file failed after retries: ";
  detail += error.message();
  detail += " (";
  detail += path;
  detail += ")";
  return Status::failure(ErrorCode::IoFailure, detail);
}

Status remove_file_if_exists(const std::string& path) noexcept {
  std::error_code error;
  std::filesystem::remove(std::filesystem::path(path), error);
  if (error) return Status::failure(ErrorCode::IoFailure, "state file could not be removed");
  return Status::ok();
}

Status rename_file(const std::string& from, const std::string& to) {
  std::error_code error;
  if (!replace_file(std::filesystem::path(from), std::filesystem::path(to), error)) {
    return Status::failure(ErrorCode::IoFailure, "state file rename failed");
  }
  return Status::ok();
}

}  // namespace ref