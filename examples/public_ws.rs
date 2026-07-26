use std::time::Duration;
use tokio_util::sync::CancellationToken;
use z_okx_rs::types::InstrumentId;
use z_okx_rs::ws::public::{PublicSubscription, PublicWsClient};
use z_okx_rs::{ClientConfig, Environment};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let instrument = InstrumentId::new("BTC-USDT")?;
    let (client, mut events) = PublicWsClient::new(
        ClientConfig::new(Environment::Production),
        vec![PublicSubscription::BboTbt { instrument }],
    )?;
    let cancel = CancellationToken::new();
    let run_cancel = cancel.clone();
    let task = tokio::spawn(async move { client.run(run_cancel).await });

    for _ in 0..10 {
        let event = tokio::time::timeout(Duration::from_secs(30), events.recv()).await??;
        println!("{event:?}");
    }

    cancel.cancel();
    task.await??;
    Ok(())
}
