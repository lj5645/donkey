use donkey::{Config, run};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // 显式安装 CryptoProvider：依赖树里 aws-lc-rs 与 ring 并存时，
    // rustls 无法自动决定用哪个，首次 TLS 握手会 panic。
    // rustls 0.23 后期把 ring provider 标成 deprecated（不再支持后量子算法），
    // 但本项目的 rustls 只启用了 ring feature，换 aws-lc-rs 需要额外的 C 构建链，
    // 因此这里保留 ring 并显式忽略该弃用警告。
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("donkey=info,tower_http=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .init();

    run(Config::from_env()?).await
}
