use async_nats::jetstream;
use futures::StreamExt;
use sea_orm::{ActiveModelTrait, ColumnTrait, Database, EntityTrait, QueryFilter, Set};
use serde_json::Value;
use solana_client::rpc_client::RpcClient;
use std::str::FromStr;
use tracing::{error, info, Level};

// Подключаем сущности из нашей общей библиотеки баз данных
use credox_database::{transactions, user_connections, users};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt().with_max_level(Level::INFO).init();

    // 1. Инициализируем коннекты к PostgreSQL, NATS и ноде Agave Core
    let db_url = "postgres://credox_admin:credox_secure_pass@localhost:5432/credox_ledger";
    let db = Database::connect(db_url).await?;
    info!("Успешно подключились к PostgreSQL.");

    let nats_client = async_nats::connect("nats://127.0.0.1:4222").await?;
    let js = jetstream::new(nats_client);

    let rpc_client = RpcClient::new("http://127.0.0.1:8899".to_string());

    // 2. Настраиваем стрим и потребителя в NATS JetStream
    let stream = js
        .get_or_create_stream(jetstream::stream::Config {
            name: "CREDOX_STREAM".to_string(),
            subjects: vec!["credox.tx.raw".to_string()],
            ..Default::default()
        })
        .await?;

    let consumer = stream
        .get_or_create_consumer(
            "collector-consumer",
            jetstream::consumer::pull::Config {
                durable_name: Some("collector-consumer".to_string()),
                ..Default::default()
            },
        )
        .await?;

    info!("Collector запущен. Ожидаем исторический датасет блокчейна из NATS...");
    let mut messages = consumer.messages().await?;

    // 3. БЕСКОНЕЧНЫЙ ЦИКЛ ОБРАБОТКИ СОБЫТИЙ ИЗ ОЧЕРЕДИ
    while let Some(msg_result) = messages.next().await {
        let msg = match msg_result {
            Ok(m) => m,
            Err(e) => {
                error!("Ошибка получения сообщения из NATS: {:?}", e);
                continue;
            }
        };

        let payload: Value = serde_json::from_slice(&msg.payload)?;
        let tx_signature = payload["tx_signature"].as_str().unwrap_or_default();
        let wallet_address = payload["wallet_address"].as_str().unwrap_or_default();
        let counterparty = payload["counterparty"].as_str().unwrap_or_default();
        let tx_type = payload["type"].as_str().unwrap_or_default();
        let amount = payload["amount"].as_u64().unwrap_or(0) as i64;

        // --- ВЕРИФИКАЦИЯ ДАННЫХ ПО RPC ---
        // Исключаем пустые события инициализации аккаунтов
        if tx_type != "ACCOUNT_CREATED" && !tx_signature.is_empty() {
            if let Ok(sig_obj) = solana_sdk::signature::Signature::from_str(tx_signature) {
                if let Ok(tx_info) = rpc_client.get_transaction(
                    &sig_obj,
                    solana_client::rpc_config::RpcTransactionConfig::default(),
                ) {
                    info!(
                        "RPC Верификация успешна! Сигнатура: {}, Слот: {}",
                        tx_signature, tx_info.slot
                    );
                }
            }
        }

        // 4. СОХРАНЯЕМ ТРАНЗАКЦИЮ В RELATIONAL DB (POSTGRESQL)
        let tx_model = transactions::ActiveModel {
            tx_signature: Set(tx_signature.to_string()),
            wallet_address: Set(wallet_address.to_string()),
            counterparty: Set(counterparty.to_string()),
            tx_type: Set(tx_type.to_string()),
            amount_lamports: Set(amount),
            block_time: Set(payload["timestamp"].as_i64().unwrap_or(0)),
            slot: Set(0), // На этапе MVP достаточно block_time, но можно вытащить и слот
        };
        let _ = transactions::Entity::insert(tx_model)
            .on_conflict_do_nothing()
            .exec(&db)
            .await;

        // 5. ЛОГИКА ГРАФА СВЯЗЕЙ (МЕГА-ПОНТ: БОРИС -> АННА)
        if tx_type == "TRANSFER_OUT" && !counterparty.is_empty() {
            info!(
                "Обнаружено ребро графа рисков: {} шлет средства -> {}",
                wallet_address, counterparty
            );

            let existing_connection = user_connections::Entity::find()
                .filter(user_connections::Column::SourceWallet.eq(wallet_address))
                .filter(user_connections::Column::DestinationWallet.eq(counterparty))
                .one(&db)
                .await?;

            if let Some(conn) = existing_connection {
                let mut active_conn: user_connections::ActiveModel = conn.into();
                active_conn.total_volume_lamports =
                    Set(active_conn.total_volume_lamports.unwrap() + amount);
                active_conn.update(&db).await?;
            } else {
                let new_conn = user_connections::ActiveModel {
                    source_wallet: Set(wallet_address.to_string()),
                    destination_wallet: Set(counterparty.to_string()),
                    total_volume_lamports: Set(amount),
                    connection_risk_weight: Set(0.0), // Рассчитает риск-менеджер
                    ..Default::default()
                };
                user_connections::Entity::insert(new_conn).exec(&db).await?;
            }
        }

        // Подтверждаем NATS, что ивент успешно обработан и его можно убрать из стрима
        msg.ack().await?;
    }

    Ok(())
}
