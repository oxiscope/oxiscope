use anyhow::{Context, Result, ensure};
use flate2::{Compression, write::GzEncoder};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{Read, Write},
    path::{Path, PathBuf},
};
use zip::write::SimpleFileOptions;

pub fn build(root: &Path, target: &str) -> Result<PathBuf> {
    ensure!(
        [
            "aarch64-apple-darwin",
            "x86_64-apple-darwin",
            "x86_64-unknown-linux-musl",
            "aarch64-unknown-linux-musl",
            "x86_64-pc-windows-msvc"
        ]
        .contains(&target),
        "unsupported package target"
    );
    let windows = target.contains("windows");
    let binary = if windows { "oxiscope.exe" } else { "oxiscope" };
    let files = [
        (
            root.join("target")
                .join(target)
                .join("release")
                .join(binary),
            binary,
        ),
        (root.join("LICENSE"), "LICENSE"),
        (root.join("README.md"), "README.md"),
        (root.join("docs/deployment.md"), "docs/deployment.md"),
        (
            root.join("docs/sdk-compatibility.md"),
            "docs/sdk-compatibility.md",
        ),
    ];
    for (path, _) in &files {
        ensure!(path.is_file(), "missing package input: {}", path.display());
    }
    let out = root.join("dist");
    fs::create_dir_all(&out)?;
    let name = format!(
        "oxiscope-{target}.{}",
        if windows { "zip" } else { "tar.gz" }
    );
    let mut tmp = tempfile::NamedTempFile::new_in(&out)?;
    if windows {
        let mut zip = zip::ZipWriter::new(tmp.as_file_mut());
        for (path, name) in &files {
            zip.start_file(
                *name,
                SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated),
            )?;
            std::io::copy(&mut fs::File::open(path)?, &mut zip)?;
        }
        zip.finish()?;
    } else {
        let encoder = GzEncoder::new(tmp.as_file_mut(), Compression::default());
        let mut tar = tar::Builder::new(encoder);
        for (path, name) in &files {
            tar.append_path_with_name(path, name)?;
        }
        tar.into_inner()?.finish()?;
    }
    tmp.as_file().sync_all()?;
    let archive = out.join(&name);
    tmp.persist(&archive)
        .context("publish local package file")?;
    let checksum = checksum(&archive)?;
    let mut sum = tempfile::NamedTempFile::new_in(&out)?;
    writeln!(sum, "{checksum}  {name}")?;
    sum.persist(out.join(format!("{name}.sha256")))?;
    Ok(archive)
}

fn checksum(path: &Path) -> Result<String> {
    let mut input = fs::File::open(path)?;
    let mut hash = Sha256::new();
    let mut bytes = [0; 65536];
    loop {
        let n = input.read(&mut bytes)?;
        if n == 0 {
            break;
        }
        hash.update(&bytes[..n]);
    }
    Ok(format!("{:x}", hash.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture(target: &str) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        let bin = dir.path().join("target").join(target).join("release");
        fs::create_dir_all(&bin).unwrap();
        let path = bin.join(if target.contains("windows") {
            "oxiscope.exe"
        } else {
            "oxiscope"
        });
        fs::write(&path, b"fixture binary").unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
        }
        fs::create_dir(dir.path().join("docs")).unwrap();
        for p in [
            "LICENSE",
            "README.md",
            "docs/deployment.md",
            "docs/sdk-compatibility.md",
        ] {
            fs::write(dir.path().join(p), p).unwrap();
        }
        dir
    }
    #[test]
    fn archives_preserve_contents_and_checksums() {
        for target in ["aarch64-apple-darwin", "x86_64-pc-windows-msvc"] {
            let dir = fixture(target);
            let archive = build(dir.path(), target).unwrap();
            let sum = fs::read_to_string(format!("{}.sha256", archive.display())).unwrap();
            assert_eq!(
                sum.split_whitespace().next().unwrap(),
                checksum(&archive).unwrap()
            );
            if target.contains("windows") {
                let mut zip = zip::ZipArchive::new(fs::File::open(archive).unwrap()).unwrap();
                assert_eq!(zip.len(), 5);
                let mut bytes = String::new();
                zip.by_name("oxiscope.exe")
                    .unwrap()
                    .read_to_string(&mut bytes)
                    .unwrap();
                assert_eq!(bytes, "fixture binary");
            } else {
                let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(
                    fs::File::open(archive).unwrap(),
                ));
                let unpack = dir.path().join("unpacked");
                tar.unpack(&unpack).unwrap();
                assert_eq!(
                    fs::read(unpack.join("oxiscope")).unwrap(),
                    b"fixture binary"
                );
                assert!(unpack.join("docs/deployment.md").is_file());
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    assert_ne!(
                        fs::metadata(unpack.join("oxiscope"))
                            .unwrap()
                            .permissions()
                            .mode()
                            & 0o111,
                        0
                    );
                }
            }
        }
    }
    #[test]
    fn rejects_missing_inputs_and_path_traversal() {
        let dir = tempfile::tempdir().unwrap();
        assert!(build(dir.path(), "../bad").is_err());
        assert!(build(dir.path(), "aarch64-apple-darwin").is_err());
        assert!(!dir.path().join("dist").exists());
    }
}
