//! ORION-4: curve25519-dalek must resolve to >= 5.1.0 everywhere.
//!
//! RUSTSEC-2026-0620 (scalar multiplication arithmetic bug in the AVX-512
//! backend) is fixed in 5.1.0. orion-bus pulls curve25519-dalek in
//! transitively through async-nats -> nkeys -> ed25519-dalek, and the
//! workspace lockfile currently pins the vulnerable 4.1.3 line.

use std::fs;
use std::path::Path;

#[test]
fn curve25519_dalek_is_not_vulnerable_to_rustsec_2026_0620() {
    let lockfile_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.lock");
    let lockfile = fs::read_to_string(&lockfile_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", lockfile_path.display()));

    // If curve25519-dalek is absent from the lockfile entirely, the advisory
    // no longer applies -- there's no vulnerable code in the dependency
    // graph to resolve to any version. Only fail when it's present below 5.1.0.
    let Some(version) = resolved_version(&lockfile, "curve25519-dalek") else {
        return;
    };

    let (major, minor) = parse_major_minor(&version);
    assert!(
        (major, minor) >= (5, 1),
        "curve25519-dalek resolved to {version}, which is vulnerable to RUSTSEC-2026-0620 \
         (fixed in 5.1.0). Found in Cargo.lock at {}",
        lockfile_path.display()
    );
}

fn resolved_version(lockfile: &str, crate_name: &str) -> Option<String> {
    let mut lines = lockfile.lines();
    while let Some(line) = lines.next() {
        if line == format!("name = \"{crate_name}\"") {
            let version_line = lines.next()?;
            let version = version_line
                .strip_prefix("version = \"")?
                .strip_suffix('"')?;
            return Some(version.to_string());
        }
    }
    None
}

fn parse_major_minor(version: &str) -> (u32, u32) {
    let mut parts = version.split('.');
    let major = parts.next().unwrap().parse().unwrap();
    let minor = parts.next().unwrap().parse().unwrap();
    (major, minor)
}
