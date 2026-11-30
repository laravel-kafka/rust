//! Compiles the code blocks of the documentation and the README as doctests.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

fn main() {
    println!("cargo::rerun-if-changed=docs");
    println!("cargo::rerun-if-changed=README.md");
    println!("cargo::rustc-check-cfg=cfg(doctest)");

    let root = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let mut files = Vec::new();
    collect(&root.join("docs"), &mut files);
    files.push(root.join("README.md"));
    files.retain(|file| file.is_file());
    files.sort();

    let mut generated = String::new();

    for (index, file) in files.iter().enumerate() {
        writeln!(
            generated,
            "#[doc = include_str!({:?})]\nmod page_{index} {{}}",
            file.display()
        )
        .unwrap();
    }

    let out = PathBuf::from(std::env::var("OUT_DIR").unwrap()).join("docs.rs");
    std::fs::write(out, generated).unwrap();
}

fn collect(directory: &Path, files: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };

    for entry in entries.flatten() {
        let path = entry.path();

        if path.is_dir() {
            collect(&path, files);
        } else if path.extension().is_some_and(|extension| extension == "md") {
            files.push(path);
        }
    }
}
