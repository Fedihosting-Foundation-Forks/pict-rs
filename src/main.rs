fn main() -> color_eyre::Result<()> {
    actix_rt::System::new().block_on(async {
        pict_rs::install_tracing()?;

        pict_rs::run().await
    })
}
