//! 编译期自动收集 `src/` 策略源码树文件清单，生成零手工维护漏项的源码指纹常量表。

use std::env;
use std::fs;
use std::path::{Path, PathBuf};

fn collect_rs_files(dir: &Path, root: &Path, out: &mut Vec<(String, PathBuf)>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_rs_files(&path, root, out);
        } else if path.extension().and_then(|s| s.to_str()) == Some("rs") {
            let rel = path
                .strip_prefix(root)
                .unwrap_or(&path)
                .to_string_lossy()
                .replace('\\', "/");
            out.push((rel, path));
        }
    }
}

fn write_slice(buf: &mut String, const_name: &str, items: &[(String, PathBuf)]) {
    buf.push_str(&format!("pub const {const_name}: &[(&str, &[u8])] = &[\n"));
    for (rel, abs) in items {
        let escaped_abs = abs.to_string_lossy().replace('\\', "\\\\").replace('"', "\\\"");
        let escaped_rel = rel.replace('\\', "\\\\").replace('"', "\\\"");
        buf.push_str(&format!(
            "    (\"{escaped_rel}\", include_bytes!(\"{escaped_abs}\")),\n"
        ));
    }
    buf.push_str("];\n\n");
}

fn main() {
    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let src_dir = manifest_dir.join("src");
    println!("cargo:rerun-if-changed={}", src_dir.display());

    let mut top_level = Vec::new();
    if let Ok(entries) = fs::read_dir(&src_dir) {
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_file() && path.extension().and_then(|s| s.to_str()) == Some("rs") {
                let rel = path
                    .strip_prefix(&src_dir)
                    .unwrap_or(&path)
                    .to_string_lossy()
                    .replace('\\', "/");
                top_level.push((rel, path));
            }
        }
    }
    top_level.sort_by(|a, b| a.0.cmp(&b.0));

    let mut arb_tree = Vec::new();
    collect_rs_files(&src_dir.join("strategy"), &src_dir, &mut arb_tree);
    arb_tree.sort_by(|a, b| a.0.cmp(&b.0));

    let mut quant_tree = Vec::new();
    collect_rs_files(&src_dir.join("quant"), &src_dir, &mut quant_tree);
    quant_tree.sort_by(|a, b| a.0.cmp(&b.0));

    let mut kline_lab_tree = Vec::new();
    collect_rs_files(&src_dir.join("screening_lab"), &src_dir, &mut kline_lab_tree);
    kline_lab_tree.retain(|(rel, _)| !rel.ends_with("/tests.rs"));
    kline_lab_tree.sort_by(|a, b| a.0.cmp(&b.0));

    for (_, abs) in top_level
        .iter()
        .chain(arb_tree.iter())
        .chain(quant_tree.iter())
        .chain(kline_lab_tree.iter())
    {
        println!("cargo:rerun-if-changed={}", abs.display());
    }

    let mut generated = String::new();
    write_slice(&mut generated, "CORE_SHARED_SOURCES", &top_level);
    write_slice(&mut generated, "ARB_STRATEGY_TREE_SOURCES", &arb_tree);
    write_slice(&mut generated, "QUANT_STRATEGY_TREE_SOURCES", &quant_tree);
    write_slice(&mut generated, "KLINE_SCREENING_LAB_SOURCES", &kline_lab_tree);

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    fs::write(out_dir.join("strategy_sources_gen.rs"), generated)
        .expect("write strategy_sources_gen.rs");
}
