#include "support/test_framework.hpp"

#include <cstring>
#include <string>

#if defined(_WIN32)
#ifndef NOMINMAX
#define NOMINMAX
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <windows.h>
#endif
#if defined(_MSC_VER)
#include <crtdbg.h>
#include <cstdlib>
#endif

namespace reftest {

int g_checks = 0;
int g_failures = 0;
const char* g_current_test = "";

std::vector<TestCase>& registry() {
  static std::vector<TestCase> cases;
  return cases;
}

Registrar::Registrar(const char* suite, const char* name, std::function<void()> body) {
  registry().push_back(TestCase{suite, name, std::move(body)});
}

void report_failure(const char* file, int line, const std::string& message) {
  ++g_failures;
  std::fprintf(stderr, "FAIL %s :: %s\n  %s:%d\n  %s\n", g_current_test, message.c_str(), file, line,
               message.c_str());
  std::fflush(stderr);
}

void report_note(const std::string& message) {
  std::fprintf(stdout, "NOTE %s :: %s\n", g_current_test, message.c_str());
  std::fflush(stdout);
}

int run_all(int argc, char** argv, const char* binary_name) {
  std::string filter;
  bool list_only = false;
  for (int i = 1; i < argc; ++i) {
    const std::string argument = argv[i];
    if (argument == "--filter" && i + 1 < argc) {
      filter = argv[++i];
    } else if (argument == "--list") {
      list_only = true;
    } else if (argument == "--help") {
      std::printf("usage: %s [--filter <substring>] [--list]\n", binary_name);
      return 0;
    } else {
      std::fprintf(stderr, "unknown argument: %s\n", argument.c_str());
      return 2;
    }
  }

  std::size_t selected = 0;
  std::size_t failed_cases = 0;
  for (const auto& test : registry()) {
    const std::string full = test.suite + "." + test.name;
    if (!filter.empty() && full.find(filter) == std::string::npos) continue;
    ++selected;
    if (list_only) {
      std::printf("%s\n", full.c_str());
      continue;
    }
    const int failures_before = g_failures;
    g_current_test = full.c_str();
    std::printf("RUN  %s\n", full.c_str());
    std::fflush(stdout);
    try {
      test.body();
    } catch (const std::exception& error) {
      report_failure(__FILE__, __LINE__, std::string("unhandled exception: ") + error.what());
    } catch (...) {
      report_failure(__FILE__, __LINE__, "unhandled non-standard exception");
    }
    if (g_failures > failures_before) {
      ++failed_cases;
      std::printf("FAIL %s\n", full.c_str());
    } else {
      std::printf("PASS %s\n", full.c_str());
    }
    std::fflush(stdout);
  }
  if (list_only) return 0;
  std::printf("\n%d checks, %d failures, %zu of %zu tests selected, %zu tests failed\n", g_checks,
              g_failures, selected, registry().size(), failed_cases);
  std::fflush(stdout);
  return g_failures == 0 ? 0 : 1;
}

}  // namespace reftest

namespace {

// An assertion or an abort ends the run with a message, never with a dialog that
// waits for somebody to close it. Child processes inherit the error mode.
void report_failures_without_dialogs() {
#if defined(_WIN32)
  SetErrorMode(SEM_FAILCRITICALERRORS | SEM_NOGPFAULTERRORBOX | SEM_NOOPENFILEERRORBOX);
#endif
#if defined(_MSC_VER)
  _set_abort_behavior(0, _WRITE_ABORT_MSG | _CALL_REPORTFAULT);
#if defined(_DEBUG)
  for (const int type : {_CRT_WARN, _CRT_ERROR, _CRT_ASSERT}) {
    _CrtSetReportMode(type, _CRTDBG_MODE_FILE);
    _CrtSetReportFile(type, _CRTDBG_FILE_STDERR);
  }
#endif
#endif
}

}  // namespace

int main(int argc, char** argv) {
  report_failures_without_dialogs();
  return ::reftest::run_all(argc, argv, "ref_tests");
}
