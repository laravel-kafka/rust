//! Compiles the code blocks of the documentation and the README as doctests.
//!
//! The docs show short fragments, like the docs of the PHP package, so each ```rust block is
//! wrapped in an async function returning `laravel::Result<()>`, with the crate imported as
//! `kafka`, and compiled without running. Blocks declaring a console command are compiled at the
//! module level instead. Blocks that declare `mod` items are not compiled.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

fn main() {
    println!("cargo::rerun-if-changed=docs");
    println!("cargo::rerun-if-changed=README.md");
    println!("cargo::rustc-check-cfg=cfg(doctest)");

    let root = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let out = PathBuf::from(std::env::var("OUT_DIR").unwrap());

    let mut files = Vec::new();
    collect(&root.join("docs"), &mut files);
    files.push(root.join("README.md"));
    files.retain(|file| file.is_file());
    files.sort();

    let mut generated = String::new();

    for file in &files {
        // The module is named after the page, so `cargo test --doc consuming_messages` filters by page.
        let name: String = file
            .strip_prefix(&root)
            .unwrap_or(file)
            .with_extension("")
            .to_string_lossy()
            .chars()
            .map(|character| {
                if character.is_ascii_alphanumeric() {
                    character.to_ascii_lowercase()
                } else {
                    '_'
                }
            })
            .collect();
        let doctests = out.join(format!("{name}.md"));
        std::fs::write(&doctests, doctests_of(&std::fs::read_to_string(file).unwrap())).unwrap();

        writeln!(
            generated,
            "#[doc = include_str!({:?})]\nmod {name} {{}}",
            doctests.display()
        )
        .unwrap();
    }

    std::fs::write(out.join("docs.rs"), generated).unwrap();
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

/// The page with only its ```rust blocks, each wrapped into a doctest. Every other block is
/// marked as text, so rustdoc doesn't treat it as Rust.
fn doctests_of(page: &str) -> String {
    let mut output = String::new();
    let mut block: Option<(String, Vec<&str>)> = None;

    for line in page.lines() {
        let trimmed = line.trim_start();

        match &mut block {
            None if trimmed.starts_with("```") => {
                block = Some((trimmed.trim_start_matches('`').trim().to_owned(), Vec::new()));
            }
            None => {}
            Some((language, lines)) if trimmed.starts_with("```") => {
                if language == "rust" && !lines.iter().any(|line| line.trim_start().starts_with("mod ")) {
                    // `#[command]` refers to its function through `super`, so a block declaring a command
                    // is compiled at the module level instead of inside a function.
                    let module_level = lines.iter().any(|line| {
                        let line = line.trim_start();
                        line.starts_with("#[command") || line.starts_with("#[laravel::console::command")
                    });

                    output.push_str("```rust,no_run\n");
                    output.push_str("# #![allow(unused)]\n");
                    if !lines.iter().any(|line| line.contains(" as kafka")) {
                        output.push_str("# use laravel_kafka as kafka;\n");
                    }
                    if !module_level {
                        output.push_str("# async fn __doc() -> laravel::Result<()> {\n");
                    }
                    for line in lines.iter() {
                        // Doctests are not compiled with `--test`, which removes test functions, so the
                        // attribute is dropped to compile them as plain functions.
                        if line.trim_start().starts_with("#[laravel::test") {
                            continue;
                        }

                        output.push_str(line);
                        output.push('\n');
                    }
                    if !module_level {
                        output.push_str("# ;\n# Ok(())\n# }\n");
                    }
                    output.push_str("# fn main() {}\n```\n\n");
                }
                block = None;
            }
            Some((_, lines)) => lines.push(line),
        }
    }

    output
}
