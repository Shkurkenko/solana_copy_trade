use anyhow::Result;
use dotenv::dotenv;
use futures_util::stream::StreamExt;
use log::{info, warn};
use solana_client::{
    nonblocking::pubsub_client::PubsubClient,
    rpc_config::{RpcTransactionLogsConfig, RpcTransactionLogsFilter},
};
use solana_sdk::{commitment_config::CommitmentConfig, pubkey::Pubkey};
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::time;

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();
    env_logger::init();

    let ws_url = env::var("RPC_WSS")
        .unwrap_or_else(|_| "wss://api.mainnet-beta.solana.com".to_string());

    let target_str = env::var("TARGET_WALLETS")?;
    let target_pubkeys: Vec<Pubkey> = target_str
        .split(',')
        .filter_map(|s| Pubkey::from_str(s.trim()).ok())
        .collect();

    if target_pubkeys.is_empty() {
        warn!("Нет валидных TARGET_WALLETS");
        return Ok(());
    }

    let pubsub = Arc::new(PubsubClient::new(&ws_url).await?);

    let config = RpcTransactionLogsConfig {
        commitment: Some(CommitmentConfig::processed()),
    };

    let mut streams = Vec::with_capacity(target_pubkeys.len());

    for pk in target_pubkeys {
        let filter = RpcTransactionLogsFilter::Mentions(vec![pk.to_string()]);

        let (stream, unsub) = pubsub
            .logs_subscribe(filter, config.clone())
            .await?;

        info!("Подписка создана → {}", pk);
        // store the unsubscribe handle so it lives as long as the stream
        streams.push((pk, Box::pin(stream), unsub));
    }

    info!("Запущено подписок: {}", streams.len());

    loop {
        let mut had_activity = false;

        for (pk, stream, _client) in &mut streams {
            while let Some(notification) = stream.next().await {
                had_activity = true;

                let value = notification.value;
                let sig = value.signature;
                let logs = value.logs;

                let is_swap_like = logs.iter().any(|log| {
                    let lc = log.to_lowercase();
                    lc.contains("swap")
                        || lc.contains("jupiter")
                        || lc.contains("raydium")
                        || lc.contains("pump.fun")
                        || lc.contains("buy")
                        || lc.contains("sell")
                });

                if is_swap_like {
                    info!("SWAP! {} → {}", pk, sig);
                    info!("Логи:\n{}", logs.join("\n"));
                }
            }
        }

        if !had_activity {
            time::sleep(Duration::from_millis(200)).await;
        }
    }
}