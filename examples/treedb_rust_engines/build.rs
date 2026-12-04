fn main() {
    if std::env::var_os("CARGO_FEATURE_TREEDB_CABI").is_none() {
        return;
    }
    let lib = std::env::var("TREEDB_C_ARCHIVE_DIR").expect("set TREEDB_C_ARCHIVE_DIR");
    println!("cargo:rerun-if-env-changed=TREEDB_C_ARCHIVE_DIR");
    println!("cargo:rerun-if-changed={lib}/libtreedb_engine_ffi.a");
    println!("cargo:rustc-link-search=native={lib}");
    println!("cargo:rustc-link-lib=static=treedb_engine_ffi");
    println!("cargo:rustc-link-lib=pthread");
    println!("cargo:rustc-link-lib=dl");
    println!("cargo:rustc-link-lib=m");
}
