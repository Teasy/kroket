use std::env;

fn main() {
    println!("cargo:rerun-if-changed=kroket-version.txt");
    println!("cargo:rerun-if-env-changed=GITHUB_SHA");
    let version = include_str!("kroket-version.txt").trim();
    let revision: u16 = version.strip_prefix('A').expect("A-series version").parse().expect("numeric version");
    let commit = env::var("GITHUB_SHA").ok().or_else(|| {
        let output = std::process::Command::new("git").args(["rev-parse", "HEAD"]).output().ok()?;
        if !output.status.success() { return None; }
        Some(String::from_utf8(output.stdout).ok()?.trim().to_owned())
    }).unwrap_or_else(|| "unknown".to_owned());
    println!("cargo:rustc-env=KROKET_VERSION={version}");
    println!("cargo:rustc-env=KROKET_GIT_COMMIT={commit}");

    if env::var("TARGET").as_deref() == Ok("x86_64-pc-windows-gnu") {
        let out = std::path::PathBuf::from(env::var_os("OUT_DIR").expect("OUT_DIR"));
        let rc = out.join("kroket-version.rc");
        let obj = out.join("kroket-version.o");
        let resource = format!(r#"
1 VERSIONINFO
FILEVERSION 0,1,{revision},0
PRODUCTVERSION 0,1,{revision},0
FILEFLAGSMASK 0x3fL
FILEFLAGS 0
FILEOS 0x40004L
FILETYPE 0x1L
FILESUBTYPE 0
BEGIN
    BLOCK "StringFileInfo"
    BEGIN
        BLOCK "040904b0"
        BEGIN
            VALUE "FileDescription", "kroket {version}"
            VALUE "FileVersion", "0.1.{revision}.0"
            VALUE "ProductName", "kroket"
            VALUE "ProductVersion", "{version}"
            VALUE "OriginalFilename", "kroket.exe"
            VALUE "Comments", "Git commit: {commit}"
        END
    END
    BLOCK "VarFileInfo"
    BEGIN
        VALUE "Translation", 0x409, 1200
    END
END
"#);
        std::fs::write(&rc, resource).expect("write version resource");
        let status = std::process::Command::new("x86_64-w64-mingw32-windres")
            .arg("-i").arg(&rc).arg("-O").arg("coff").arg("-o").arg(&obj)
            .status().expect("start windres");
        assert!(status.success(), "windres failed");
        println!("cargo:rustc-link-arg-bin=krokiet={}", obj.display());
    }

    if env::var("SLINT_STYLE").is_err() || env::var("SLINT_STYLE") == Ok(String::new()) {
        slint_build::compile_with_config("ui/main_window.slint", slint_build::CompilerConfiguration::new().with_style("fluent-dark".into())).expect("Unable to compile slint file");
    } else {
        slint_build::compile("ui/main_window.slint").expect("Unable to compile slint file");
    }
}
