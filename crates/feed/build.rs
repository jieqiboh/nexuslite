//! Builds the fake vendor SDK (C++) and the thin C++ shim that exposes it
//! through the C ABI in fakefeed.h.
fn main() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fakefeed");
    for f in ["fakefeed.h", "vendor.hpp", "vendor.cpp", "shim.cpp"] {
        println!("cargo:rerun-if-changed={}", dir.join(f).display());
    }
    cc::Build::new()
        .cpp(true)
        .file(dir.join("vendor.cpp"))
        .file(dir.join("shim.cpp"))
        .include(&dir)
        .std("c++17")
        .warnings(true)
        .extra_warnings(true)
        .warnings_into_errors(true)
        .compile("fakefeed");
}
