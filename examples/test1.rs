use dotenv::dotenv;
use env_logger::Env;
use futures_util::stream::StreamExt;
use log::{info, warn};
use solana_client::nonblocking::pubsub_client::PubsubClient;
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_client::rpc_config::RpcAccountInfoConfig;
use solana_sdk::commitment_config::CommitmentConfig;
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::Signature;
use solana_transaction_status::{option_serializer::OptionSerializer, UiTransactionEncoding};
use std::env;
use std::str::FromStr;

#[tokio::main]
async fn main() {
    dotenv().ok();

    env_logger::Builder::from_env(Env::default().default_filter_or("info")).init();

    info!("Запуск solana-copy-dryrun...");

    let rpc_http =
        env::var("RPC_HTTP").unwrap_or("https://api.mainnet-beta.solana.com".to_string());
    let ws_url = env::var("RPC_WSS").unwrap_or("wss://api.mainnet-beta.solana.com".to_string());

    let target_str = env::var("TARGET_WALLETS").unwrap_or_default();
    if target_str.is_empty() {
        warn!("Добавь TARGET_WALLETS в .env (base58 адреса через запятую)");
        return;
    }

    let target_pubkeys: Vec<Pubkey> = target_str
        .split(',')
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|s| Pubkey::from_str(s).expect("Неверный pubkey"))
        .collect();

    if target_pubkeys.is_empty() {
        warn!("Нет валидных wallets");
        return;
    }

    info!(
        "Мониторим {} wallets: {:?}",
        target_pubkeys.len(),
        target_pubkeys
    );

    let pubsub_client = PubsubClient::new(&ws_url).await.expect("WS connect failed");
    let rpc_client = RpcClient::new(rpc_http);

    let mut streams = vec![];

    for pubkey in &target_pubkeys {
        let config = RpcAccountInfoConfig {
            encoding: None,
            commitment: Some(CommitmentConfig::processed()),
            data_slice: None,
            min_context_slot: None,
        };

        let (stream, _unsub) = pubsub_client
            .account_subscribe(pubkey, Some(config))
            .await
            .expect("Subscribe failed");

        streams.push(stream);
    }

    info!("Мониторинг запущен. Ждём активности...");

    loop {
        for (i, stream) in streams.iter_mut().enumerate() {
            if let Some(response) = stream.next().await {
                let slot = response.context.slot;
                info!(
                    "🔥 Активность от wallet #{} ({}): слот {}",
                    i, target_pubkeys[i], slot
                );

                let signatures = match rpc_client
                    .get_signatures_for_address(&target_pubkeys[i])
                    .await
                {
                    Ok(sigs) => sigs,
                    Err(e) => {
                        warn!("get_signatures error: {}", e);
                        continue;
                    }
                };

                if let Some(latest) = signatures.first() {
                    let sig = Signature::from_str(&latest.signature).unwrap();
                    info!("Последняя tx: https://solscan.io/tx/{}", sig);

                    match rpc_client
                        .get_transaction(&sig, UiTransactionEncoding::Base64)
                        .await
                    {
                        Ok(tx_status) => {
                            if let Some(meta) = tx_status.transaction.meta {
                                if let OptionSerializer::Some(logs) = meta.log_messages {
                                    // <-- фикс здесь
                                    let logs_lower: Vec<String> =
                                        logs.iter().map(|m: &String| m.to_lowercase()).collect();

                                    let is_swap = logs_lower.iter().any(|msg: &String| {
                                        msg.contains("swap")
                                            || msg.contains("buy")
                                            || msg.contains("pump")
                                            || msg.contains("raydium")
                                            || msg.contains("jupiter")
                                            || msg.contains("create") && msg.contains("pool")
                                    });

                                    if is_swap {
                                        info!("🚀 Обнаружен BUY/SELL или пул!");
                                        info!("   Логи: {:?}", logs);
                                        info!("   Симуляция: COPY BUY 0.1 SOL (dry-run)");
                                        info!("   Estimated: placeholder");
                                    }
                                }
                            }
                        }
                        Err(e) => warn!("get_transaction error: {}", e),
                    }
                }
            }
        }

        tokio::time::sleep(tokio::time::Duration::from_millis(300)).await;
    }
}