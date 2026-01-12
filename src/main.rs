use anyhow::Result;
use dotenv::dotenv;
use futures_util::stream::StreamExt;
use log::{info, warn, error};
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
use chrono::Local;
use std::fs::{OpenOptions, File};
use std::io::{Write, BufWriter};
use tokio::sync::Mutex;
use std::path::Path;

// Структура для логгера
struct FileLogger {
    writer: Mutex<BufWriter<File>>,
}

impl FileLogger {
    fn new(log_file: &str) -> Result<Self> {
        // Создаем директорию для логов если её нет
        if let Some(parent) = Path::new(log_file).parent() {
            std::fs::create_dir_all(parent)?;
        }
        
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(log_file)?;
        
        let writer = BufWriter::new(file);
        
        Ok(Self {
            writer: Mutex::new(writer),
        })
    }
    
    async fn write(&self, message: &str) {
        let timestamp = Local::now().format("%Y-%m-%d %H:%M:%S%.3f");
        let log_line = format!("[{}] {}\n", timestamp, message);
        
        match self.writer.lock().await.write_all(log_line.as_bytes()) {
            Ok(_) => {},
            Err(e) => eprintln!("Ошибка записи в лог-файл: {}", e),
        }
    }
    
    async fn flush(&self) {
        if let Err(e) = self.writer.lock().await.flush() {
            eprintln!("Ошибка сброса буфера логов: {}", e);
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();
    env_logger::init();
    
    // Настройка файлового логгера
    let log_dir = env::var("LOG_DIR").unwrap_or_else(|_| "./logs".to_string());
    let log_file = format!("{}/solana_monitor_{}.log", 
        log_dir, 
        Local::now().format("%Y%m%d")
    );
    
    let file_logger = Arc::new(FileLogger::new(&log_file)?);
    info!("Логи записываются в: {}", log_file);

    let ws_url = env::var("RPC_WSS")
        .unwrap_or_else(|_| "wss://api.mainnet-beta.solana.com".to_string());

    let target_str = env::var("TARGET_WALLETS")?;
    let target_pubkeys: Vec<Pubkey> = target_str
        .split(',')
        .filter_map(|s| Pubkey::from_str(s.trim()).ok())
        .collect();

    if target_pubkeys.is_empty() {
        warn!("Нет валидных TARGET_WALLETS");
        file_logger.write("Нет валидных TARGET_WALLETS").await;
        return Ok(());
    }

    let pubsub = Arc::new(PubsubClient::new(&ws_url).await?);

    let config = RpcTransactionLogsConfig {
        commitment: Some(CommitmentConfig::processed()),
    };

    let mut streams = Vec::with_capacity(target_pubkeys.len());

    for pk in &target_pubkeys {
        let filter = RpcTransactionLogsFilter::Mentions(vec![pk.to_string()]);

        let (stream, unsub) = pubsub
            .logs_subscribe(filter, config.clone())
            .await?;

        info!("Подписка создана → {}", pk);
        file_logger.write(&format!("Подписка создана → {}", pk)).await;
        streams.push((pk.clone(), Box::pin(stream), unsub));
    }

    info!("Запущено подписок: {}", streams.len());
    file_logger.write(&format!("Запущено подписок: {}", streams.len())).await;
    file_logger.flush().await;

    // Счётчик для периодического сброса буфера
    let mut flush_counter = 0;
    const FLUSH_INTERVAL: u64 = 100; // Сбрасывать буфер каждые 100 сообщений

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
                    
                    // Записываем в файл
                    let log_message = format!("SWAP! {} → {}", pk, sig);
                    file_logger.write(&log_message).await;
                    
                    // Также записываем логи транзакции
                    let logs_message = format!("Логи транзакции {}:\n{}", 
                        sig, 
                        logs.join("\n")
                    );
                    file_logger.write(&logs_message).await;
                    
                    flush_counter += 1;
                    
                    // Периодически сбрасываем буфер
                    if flush_counter >= FLUSH_INTERVAL {
                        file_logger.flush().await;
                        flush_counter = 0;
                    }
                }
            }
        }

        if !had_activity {
            time::sleep(Duration::from_millis(200)).await;
        }
    }
}

// Для удобства можно добавить отдельный модуль логгера
mod logger {
    use super::*;
    
    pub struct Logger {
        console_enabled: bool,
        file_logger: Option<Arc<FileLogger>>,
    }
    
    impl Logger {
        pub fn new(console: bool, log_file: Option<&str>) -> Result<Self> {
            let file_logger = if let Some(file) = log_file {
                Some(Arc::new(FileLogger::new(file)?))
            } else {
                None
            };
            
            Ok(Self {
                console_enabled: console,
                file_logger,
            })
        }
        
        pub async fn info(&self, message: &str) {
            if self.console_enabled {
                info!("{}", message);
            }
            
            if let Some(logger) = &self.file_logger {
                logger.write(&format!("INFO: {}", message)).await;
            }
        }
        
        pub async fn warn(&self, message: &str) {
            if self.console_enabled {
                warn!("{}", message);
            }
            
            if let Some(logger) = &self.file_logger {
                logger.write(&format!("WARN: {}", message)).await;
            }
        }
        
        pub async fn error(&self, message: &str) {
            if self.console_enabled {
                error!("{}", message);
            }
            
            if let Some(logger) = &self.file_logger {
                logger.write(&format!("ERROR: {}", message)).await;
            }
        }
        
        pub async fn flush(&self) {
            if let Some(logger) = &self.file_logger {
                logger.flush().await;
            }
        }
    }
}