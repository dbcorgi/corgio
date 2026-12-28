//! Repository self-checks for rules the compiler and clippy cannot enforce.

use std::fs;
use std::path::{Path, PathBuf};

// Collects the files under `dir`, skipping build output.
fn collect(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            if path.file_name().is_some_and(|name| name != "target") {
                collect(&path, files);
            }
        } else {
            files.push(path);
        }
    }
}

fn is_hangul(c: char) -> bool {
    matches!(c, '\u{1100}'..='\u{11FF}' | '\u{3130}'..='\u{318F}' | '\u{AC00}'..='\u{D7AF}')
}

/// Comments and documentation are written in English. Catches Hangul in the sources, tests, examples, CI
/// configuration, manifests, and Markdown files of the repository.
#[test]
fn no_file_contains_hangul() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    for dir in ["corgio", "corgio-http", "examples", ".github"] {
        collect(&root.join(dir), &mut files);
    }
    for entry in fs::read_dir(root).unwrap() {
        let path = entry.unwrap().path();
        let checked = path
            .extension()
            .is_some_and(|extension| extension == "toml" || extension == "md");
        if path.is_file() && checked {
            files.push(path);
        }
    }
    assert!(files.len() > 50, "found only {} files", files.len());
    let mut found = Vec::new();
    for path in files {
        // Files that are not UTF-8 text are not checked.
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        for (number, line) in text.lines().enumerate() {
            if line.chars().any(is_hangul) {
                found.push(format!("{}:{}", path.display(), number + 1));
            }
        }
    }
    assert!(found.is_empty(), "Hangul found in:\n{}", found.join("\n"));
}
