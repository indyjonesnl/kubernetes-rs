//! `homedir.HomeDir` (`client-go/util/homedir/homedir.go`).

use std::path::PathBuf;

/// The current user's home directory; `None` when none is set.
pub fn home_dir(getenv: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    if cfg!(windows) {
        windows_home_dir(getenv)
    } else {
        set(getenv, "HOME").map(PathBuf::from)
    }
}

fn set(getenv: &dyn Fn(&str) -> Option<String>, key: &str) -> Option<String> {
    getenv(key).filter(|v| !v.is_empty())
}

fn windows_home_dir(getenv: &dyn Fn(&str) -> Option<String>) -> Option<PathBuf> {
    let home = set(getenv, "HOME");
    let drive_path = set(getenv, "HOMEDRIVE")
        .zip(set(getenv, "HOMEPATH"))
        .map(|(drive, path)| drive + &path);
    let profile = set(getenv, "USERPROFILE");
    // The first holding a `.kube\config`.
    if let Some(dir) = [&home, &drive_path, &profile]
        .into_iter()
        .flatten()
        .map(PathBuf::from)
        .find(|p| p.join(".kube").join("config").exists())
    {
        return Some(dir);
    }
    // Else the first writable, else the first existing, else the first set.
    let candidates: Vec<PathBuf> = [home, profile, drive_path]
        .into_iter()
        .flatten()
        .map(PathBuf::from)
        .collect();
    let writable = |p: &&PathBuf| {
        std::fs::metadata(p).is_ok_and(|m| m.is_dir() && !m.permissions().readonly())
    };
    candidates
        .iter()
        .find(writable)
        .or_else(|| candidates.iter().find(|p| p.exists()))
        .or_else(|| candidates.first())
        .cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn windows_prefers_the_directory_with_a_kubeconfig() {
        let dir = tempfile::tempdir().unwrap();
        let (home, profile) = (dir.path().join("home"), dir.path().join("profile"));
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(profile.join(".kube")).unwrap();
        let env = |key: &str| match key {
            "HOME" => Some(home.to_str().unwrap().to_string()),
            "USERPROFILE" => Some(profile.to_str().unwrap().to_string()),
            _ => None,
        };
        assert_eq!(windows_home_dir(&env), Some(home.clone()));
        std::fs::write(profile.join(".kube").join("config"), "").unwrap();
        assert_eq!(windows_home_dir(&env), Some(profile.clone()));
    }

    #[test]
    fn windows_works_without_home() {
        let env = |key: &str| (key == "USERPROFILE").then(|| "/nonexistent".to_string());
        assert_eq!(windows_home_dir(&env), Some(PathBuf::from("/nonexistent")));
    }
}
