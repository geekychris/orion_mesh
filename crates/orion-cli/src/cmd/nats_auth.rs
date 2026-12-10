//! `orion nats-auth` — generate per-node NATS identities (ORION-7).
//!
//! Writes, into `--out-dir`:
//! - `nats-authorization.conf`: the `authorization { users = [...] }` block to
//!   `include` from `nats-server.conf` (one user per node with its own subject
//!   permissions, plus the controller),
//! - `controller.secret` and `<node>.secret`: the plaintext secrets, mode 0600,
//!   to be set as `ORION_NATS_USER` / `ORION_NATS_PASSWORD` on each process.
//!
//! Secrets are never printed. Existing files are not overwritten unless
//! `--force` is given, so re-running cannot silently rotate live credentials.

use anyhow::{Context, Result, bail};
use clap::Args as ClapArgs;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

#[derive(ClapArgs, Debug)]
pub struct Args {
    /// Node id to create an identity for (repeatable).
    #[arg(long = "node", required = true)]
    pub nodes: Vec<String>,
    /// Directory to write the config block and secret files into.
    #[arg(long, default_value = "orion-nats-auth")]
    pub out_dir: PathBuf,
    /// Overwrite existing files (rotates secrets).
    #[arg(long)]
    pub force: bool,
}

fn new_secret() -> String {
    format!(
        "{}{}",
        uuid::Uuid::new_v4().simple(),
        uuid::Uuid::new_v4().simple()
    )
}

fn write_private(path: &Path, body: &str, force: bool) -> Result<()> {
    let mut opts = fs::OpenOptions::new();
    opts.write(true);
    if force {
        opts.create(true).truncate(true);
    } else {
        opts.create_new(true);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(path)
        .with_context(|| format!("creating {} (use --force to overwrite)", path.display()))?;
    f.write_all(body.as_bytes())
        .with_context(|| format!("writing {}", path.display()))
}

/// Generate secrets and the config for `nodes`. Returns
/// `(config, controller_secret, node secrets)`.
#[allow(clippy::type_complexity)]
pub fn generate(nodes: &[String]) -> Result<(String, String, Vec<(String, String)>)> {
    let controller = new_secret();
    let pairs: Vec<(String, String)> = nodes.iter().map(|n| (n.clone(), new_secret())).collect();
    let conf = orion_auth::nats::render_nats_authorization(&controller, &pairs)
        .context("building the nats-server authorization block")?;
    Ok((conf, controller, pairs))
}

pub fn run(a: Args) -> Result<()> {
    // Validate before touching the filesystem.
    let (conf, controller, pairs) = generate(&a.nodes)?;
    fs::create_dir_all(&a.out_dir).with_context(|| format!("creating {}", a.out_dir.display()))?;
    write_private(&a.out_dir.join("nats-authorization.conf"), &conf, a.force)?;
    write_private(&a.out_dir.join("controller.secret"), &controller, a.force)?;
    for (id, secret) in &pairs {
        write_private(&a.out_dir.join(format!("{id}.secret")), secret, a.force)?;
    }
    println!(
        "wrote {} identities to {}",
        pairs.len() + 1,
        a.out_dir.display()
    );
    println!(
        "1. add `include \"nats-authorization.conf\"` to nats-server.conf and reload nats-server"
    );
    println!(
        "2. controller: ORION_NATS_USER=controller ORION_NATS_PASSWORD=$(cat controller.secret)"
    );
    println!("3. each agent: ORION_NATS_PASSWORD=$(cat <node>.secret) (the user is its --node-id)");
    if pairs.is_empty() {
        bail!("no nodes given");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_distinct_secrets_and_per_node_blocks() {
        let (conf, ctl, pairs) = generate(&["a".into(), "b".into()]).unwrap();
        assert_ne!(pairs[0].1, pairs[1].1);
        assert_ne!(ctl, pairs[0].1);
        assert!(conf.contains("orion.heartbeat.a") && conf.contains("orion.heartbeat.b"));
        assert!(!conf.contains("\"orion.heartbeat\""));
    }

    #[test]
    fn rejects_bad_and_duplicate_nodes() {
        assert!(generate(&["a.b".into()]).is_err());
        assert!(generate(&["a".into(), "a".into()]).is_err());
        assert!(generate(&["controller".into()]).is_err());
    }

    #[test]
    fn refuses_to_overwrite_without_force() {
        let d = std::env::temp_dir().join(format!("orion-natsauth-{}", uuid::Uuid::new_v4()));
        let args = |force| Args {
            nodes: vec!["n1".into()],
            out_dir: d.clone(),
            force,
        };
        run(args(false)).unwrap();
        assert!(run(args(false)).is_err());
        run(args(true)).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let m = fs::metadata(d.join("n1.secret"))
                .unwrap()
                .permissions()
                .mode();
            assert_eq!(m & 0o777, 0o600);
        }
        let _ = fs::remove_dir_all(&d);
    }
}
