use session_search::scope::path_is_within;

#[test]
fn traversal_and_sibling_are_outside_scope() {
    assert!(!path_is_within("/repo-a/../repo-b", "/repo-a"));
    assert!(!path_is_within("/repo-a2", "/repo-a"));
    assert!(path_is_within("/repo-a/sub", "/repo-a"));
}

#[test]
fn symlink_escape_is_outside_scope() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let other = tmp.path().join("other");
    std::fs::create_dir(&repo).unwrap();
    std::fs::create_dir(&other).unwrap();
    std::os::unix::fs::symlink(&other, repo.join("escape")).unwrap();
    assert!(!path_is_within(
        repo.join("escape").to_str().unwrap(),
        repo.to_str().unwrap()
    ));
}
