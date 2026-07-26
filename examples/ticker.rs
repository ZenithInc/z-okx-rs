use z_okx_rs::rest::RestClient;
use z_okx_rs::types::InstrumentId;
use z_okx_rs::{ClientConfig, Environment};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = RestClient::public(ClientConfig::new(Environment::Production))?;
    let ticker = client.ticker(&InstrumentId::new("BTC-USDT")?).await?;
    println!("{} last={}", ticker.instrument, ticker.last);
    Ok(())
}
