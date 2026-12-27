use std::env;
use std::path::PathBuf;

fn main() {
    println!("cargo:rerun-if-env-changed=AETHERLSM_LIB_DIR");
    println!("cargo:rerun-if-changed=../../include/aether/c_api.h");

    let lib_dir = if let Ok(dir) = env::var("AETHERLSM_LIB_DIR") {
        PathBuf::from(dir)
    } else {
        let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").unwrap());
        manifest_dir.join("../../build")
    };

    let lib_dir = lib_dir.canonicalize().unwrap_or(lib_dir);
    println!("cargo:rustc-link-search=native={}", lib_dir.display());
    println!("cargo:rustc-link-lib=dylib=aetherlsm");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{}", lib_dir.display());
}
