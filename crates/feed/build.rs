fn main() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fakefeed");
    println!("cargo:rerun-if-changed={}", dir.join("fakefeed.c").display());
    println!("cargo:rerun-if-changed={}", dir.join("fakefeed.h").display());
    cc::Build::new()
        .file(dir.join("fakefeed.c"))
        .include(&dir)
        .std("c11")
        .warnings(true)
        .extra_warnings(true)
        .warnings_into_errors(true)
        .compile("fakefeed");
    // fakefeed.c uses math.h (round, fabs).
    println!("cargo:rustc-link-lib=m");
}
