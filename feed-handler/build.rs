fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=../proto/market_event.proto");
    tonic_build::configure()
        .build_server(false)
        .compile(&["../proto/market_event.proto"], &["../proto"])?;
    Ok(())
}
