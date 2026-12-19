use std::{env, fs, process};

fn main() {
    println!("cargo:rerun-if-changed=../dist/index.html");
    println!("cargo:rerun-if-changed=../dist/app.js");
    println!("cargo:rerun-if-changed=../dist/styles.css");
    println!("cargo:rerun-if-changed=../dist/launch.html");
    println!("cargo:rerun-if-changed=../dist/launch.js");
    println!("cargo:rerun-if-changed=../dist/launch.css");
    println!("cargo:rerun-if-changed=../dist/update.html");
    println!("cargo:rerun-if-changed=../dist/update.js");
    println!("cargo:rerun-if-changed=../dist/update.css");
    println!("cargo:rerun-if-changed=../dist/spinner_text.svg");
    println!("cargo:rerun-if-changed=../dist/pairing.html");
    println!("cargo:rerun-if-changed=../dist/pairing.js");
    println!("cargo:rerun-if-changed=../dist/pairing.css");
    println!("cargo:rerun-if-changed=../dist/mapping.html");
    println!("cargo:rerun-if-changed=../dist/mapping.js");
    println!("cargo:rerun-if-changed=../dist/mapping.css");
    check_staged_files();
    tauri_build::build()
}

/// The Server sidecar and the PDFium library that tauri.conf.json bundles are
/// gitignored and staged before packaging. A plain cargo build in the dev
/// profile (check, clippy, test) leaves an unstaged one out of the config with
/// a warning, and reruns this script on every build until it is staged. Every
/// other build refuses a missing or empty one: the release profile (`tauri
/// build`, the Nix package), `tauri/custom-protocol` (`tauri build --debug`)
/// and a set `TAURI_CONFIG` (the CLI's `--config`).
fn check_staged_files() {
    let target = env::var("TARGET").unwrap();
    let (exe, library) = if target.contains("windows") {
        (".exe", "pdfium.dll")
    } else if target.contains("apple") {
        ("", "libpdfium.dylib")
    } else {
        ("", "libpdfium.so")
    };
    let files = [
        (
            format!("binaries/panoptikon-{target}{exe}"),
            r#""externalBin":null"#,
        ),
        (
            format!("resources/pdfium/{library}"),
            r#""resources":null,"macOS":{"frameworks":null}"#,
        ),
    ];
    let lenient = env::var("PROFILE").as_deref() == Ok("debug")
        && tauri_build::is_dev()
        && env::var_os("TAURI_CONFIG").is_none();
    let mut omitted = Vec::new();
    for (file, keys) in &files {
        println!("cargo:rerun-if-changed={file}");
        if fs::metadata(file).is_ok_and(|meta| meta.is_file() && meta.len() > 0) {
            continue;
        }
        if lenient {
            println!("cargo:warning={file} is not staged and is left out of this dev build");
        } else {
            eprintln!("{file} is missing or empty: stage the real file before this build");
        }
        omitted.push(*keys);
    }
    if omitted.is_empty() {
        return;
    }
    if !lenient {
        process::exit(1);
    }
    let config = format!(r#"{{"bundle":{{{}}}}}"#, omitted.join(","));
    // SAFETY: the build script has no other threads yet.
    unsafe { env::set_var("TAURI_CONFIG", config) };
}
