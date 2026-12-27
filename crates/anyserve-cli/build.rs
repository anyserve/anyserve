use std::path::{Path, PathBuf};
use std::{env, fs};

fn collect_assets(root: &Path, dir: &Path, out: &mut Vec<(String, PathBuf)>) {
    println!("cargo:rerun-if-changed={}", dir.display());
    let mut entries: Vec<_> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read {}: {e}", dir.display()))
        .map(|e| e.expect("dir entry"))
        .collect();
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let path = entry.path();
        let ft = entry.file_type().expect("stat asset");
        if ft.is_dir() {
            collect_assets(root, &path, out);
        } else if ft.is_file() {
            println!("cargo:rerun-if-changed={}", path.display());
            let rel = path
                .strip_prefix(root)
                .expect("asset inside dist root")
                .to_string_lossy()
                .replace('\\', "/");
            out.push((format!("/{rel}"), path));
        }
    }
}

fn content_type_for(path: &str) -> &'static str {
    match Path::new(path).extension().and_then(|s| s.to_str()) {
        Some("html") => "text/html; charset=utf-8",
        Some("js" | "mjs") => "application/javascript; charset=utf-8",
        Some("css") => "text/css; charset=utf-8",
        Some("svg") => "image/svg+xml",
        Some("json" | "map") => "application/json; charset=utf-8",
        Some("wasm") => "application/wasm",
        Some("png") => "image/png",
        Some("ico") => "image/x-icon",
        Some("bin") => "application/octet-stream",
        _ => "application/octet-stream",
    }
}

fn main() {
    if env::var_os("CARGO_FEATURE_EMBED_CONSOLE").is_none() {
        return;
    }
    println!("cargo:rerun-if-env-changed=ANYSERVE_CONSOLE_DIST_DIR");
    let manifest_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    let dist_dir = env::var_os("ANYSERVE_CONSOLE_DIST_DIR")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| manifest_dir.join("../../console/dist"));
    assert!(
        dist_dir.join("index.html").is_file(),
        "embed-console requires built Console assets at {}; run `npm --prefix console run build`",
        dist_dir.display()
    );

    let abs_dist = dist_dir.canonicalize().expect("canonicalize dist dir");
    let mut assets = Vec::new();
    collect_assets(&abs_dist, &abs_dist, &mut assets);
    assets.sort_by(|a, b| a.0.cmp(&b.0));

    let mut out = String::from("pub(crate) const EMBEDDED_CONSOLE_ASSETS: &[EmbeddedAsset] = &[\n");
    for (url_path, abs_path) in assets {
        let ct = content_type_for(&url_path);
        let immutable = url_path.starts_with("/assets/");
        let path_str = abs_path.to_str().expect("UTF-8 asset path");
        out.push_str(&format!(
            "    EmbeddedAsset {{ path: {url_path:?}, content_type: {ct:?}, immutable: {immutable}, bytes: include_bytes!({path_str:?}) }},\n"
        ));
    }
    out.push_str("];\n");
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").unwrap()).join("embedded_console_assets.rs"),
        out,
    )
    .expect("write embedded_console_assets.rs");
}
