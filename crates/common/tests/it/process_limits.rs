use kubernetes_rs_common::process::set_num_files;

/// `SetNumFiles` sets both the soft and the hard limit
/// (pkg/util/rlimit/rlimit_linux.go). nextest runs each test in its own
/// process, so lowering it here touches nothing else.
#[test]
#[cfg(target_os = "linux")]
fn set_num_files_sets_soft_and_hard_limits() {
    set_num_files(512).unwrap();
    let mut got = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: `got` is a valid out-pointer for the call.
    assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut got) }, 0);
    assert_eq!((got.rlim_cur, got.rlim_max), (512, 512));
}
