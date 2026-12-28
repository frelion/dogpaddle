use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=PG_CONFIG");
    let pg_config = std::env::var("PG_CONFIG").unwrap_or_else(|_| "pg_config".to_string());
    if let Ok(output) = Command::new(pg_config).arg("--libdir").output()
        && output.status.success()
        && let Ok(libdir) = String::from_utf8(output.stdout)
    {
        let libdir = libdir.trim();
        if !libdir.is_empty() {
            println!("cargo:rustc-link-search=native={libdir}");
        }
    }
    println!("cargo:rustc-link-lib=pq");
}
