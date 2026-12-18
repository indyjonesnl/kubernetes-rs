// mimalloc as the global allocator (off by default; `--features mimalloc`).
// Required for the musl static builds — musl's default allocator is ~10x
// slower under multi-threaded lock contention — and lowers idle RSS (#1041).
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

// Plain `fn main`, not `#[tokio::main] async fn main`: see `cli::main_blocking`.
fn main() -> anyhow::Result<()> {
    kubernetes_rs_controller_manager::cli::main_blocking()
}
