// Asks Rust code in the driver to write past the end of a C++ buffer, which ASan must report.
// Otherwise the driver isn't instrumented, or doesn't share the ASan runtime with C++, and the
// suite would miss its memory errors.

#include <dlfcn.h>
#include <cstdio>

int main(int argc, char** argv) {
  void* library = argc == 2 ? dlopen(argv[1], RTLD_NOW | RTLD_LOCAL) : nullptr;
  void* canary = library ? dlsym(library, "spanner_adbc_asan_canary") : nullptr;
  if (canary == nullptr) {
    std::fprintf(stderr, "the driver has no canary: %s\n", dlerror());
    return 2;
  }
  auto* buffer = new unsigned char[16];
  reinterpret_cast<void (*)(unsigned char*, size_t)>(canary)(buffer, 16);
  std::fprintf(stderr, "ASan did not report the overflow\n");
  delete[] buffer;
  return 0;
}
