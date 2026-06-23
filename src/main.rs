use async_nats::jetstream;
use futures::StreamExt;
use sea_orm::{
    entity::prelude::*,
    sea_query::OnConflict,
    ActiveModelTrait,
    ActiveValue::NotSet,
    ColumnTrait,
    Database,
    EntityTrait,
    QueryFilter,
    Set,
};
use serde_json::Value;
use tracing::{error, info, Level};

// ====================================================================
// 📊 СУЩНОСТИ SEAORM (ТАБЛИЦЫ ЛЕДЖЕРА И СВЯЗЕЙ)
// ====================================================================
pub mod transactions {
    use super::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "transactions")]
    pub struct Model {
        #[sea_orm(primary_key, auto_increment = false)]
        pub tx_signature: String,
        pub wallet_address: String,
        pub counterparty: String,
        pub tx_type: String,
        pub amount_lamports: i64,
        pub block_time: i64,
        pub slot: i64,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

pub mod user_connections {
    use super::*;
    #[derive(Clone, Debug, PartialEq, DeriveEntityModel)]
    #[sea_orm(table_name = "user_connections")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub source_wallet: String,
        pub destination_wallet: String,
        pub total_volume_lamports: i64,
        pub connection_risk_weight: f32,
    }
    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}
    impl ActiveModelBehavior for ActiveModel {}
}

// ====================================================================
// 🏁 ГЛАВНЫЙ АСИНХРОННЫЙ ДВИЖОК КОЛЛЕКТОРА
// ====================================================================
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt().with_max_level(Level::INFO).init();

    // 1. Подключаемся к Postgres по внутреннему DNS докера
    let db_url = "postgres://credox_admin:credox_secure_pass@credox-pg:5432/credox_ledger";
    let db = Database::connect(db_url).await?;
    info!("Успешно подключились к PostgreSQL.");

    // 2. Инициализируем брокер NATS JetStream
    let nats_client = async_nats::connect("nats://credox-nats:4222").await?;
    let js = jetstream::new(nats_client);

    // 3. Создаем или подключаемся к существующему стриму
    let stream = js
        .get_or_create_stream(jetstream::stream::Config {
            name: "CREDOX_STREAM".to_string(),
            subjects: vec!["credox.tx.raw".to_string()],
            ..Default::default()
        })
        .await?;

    // 4. Настраиваем Pull Consumer с защитой от таймаутов простоя (Heartbeats)
     let consumer = stream
        .get_or_create_consumer(
            "collector-consumer",
            jetstream::consumer::pull::Config {
                durable_name: Some("collector-consumer".to_string()),
                // УБРАЛИ ОТСЮДА ПОЛЕ heartbeat!
                ..Default::default()
            },
        )
        .await?;

    info!("Collector запущен. Слушаем шину NATS JetStream...");

    // 🔁 БРОНЕБОЙНЫЙ ЦИКЛ ОБРАБОТКИ СОБЫТИЙ С АВТОПЕРЕПОДКЛЮЧЕНИЕМ gRPC-ПОТОКА
    loop {
        let mut messages = match consumer.messages().await {
            Ok(msg_stream) => msg_stream,
            Err(e) => {
                error!("Не удалось открыть поток сообщений NATS: {:?}. Повтор через 2 сек...", e);
                tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                continue;
            }
        };

        info!("Поток gRPC NATS JetStream успешно открыт. Ожидаем Web3-события...");

        // Читаем сообщения из стрима, пока сокет не порвется брокером
        while let Some(msg_result) = messages.next().await {
            let msg = match msg_result {
                Ok(m) => m,
                Err(e) => {
                    // Если поймали MissingHeartbeat или 503 — выходим из while-цикла,
                    // и внешний loop мгновенно пересоздаст поток messages!
                    error!("⚠️ Поток NATS прерван ({:?}). Переподключение...", e);
                    break; 
                }
            };

            let payload: Value = match serde_json::from_slice(&msg.payload) {
                Ok(p) => p,
                Err(_) => {
                    let _ = msg.ack().await;
                    continue;
                }
            };

            let tx_signature = payload["tx_signature"].as_str().unwrap_or_default();
            let wallet_address = payload["wallet_address"].as_str().unwrap_or_default();
            let counterparty = payload["counterparty"].as_str().unwrap_or_default();
            let tx_type = payload["type"].as_str().unwrap_or_default();
            let amount = payload["amount"].as_u64().unwrap_or(0) as i64;

            info!(
                "Обработка события из очереди. Тип: {}, Кошелек: {}",
                tx_type, wallet_address
            );

            // 1. Идемпотентно пишем транзакцию в PostgreSQL леджер
            let tx_model = transactions::ActiveModel {
                tx_signature: Set(tx_signature.to_string()),
                wallet_address: Set(wallet_address.to_string()),
                counterparty: Set(counterparty.to_string()),
                tx_type: Set(tx_type.to_string()),
                amount_lamports: Set(amount),
                block_time: Set(payload["timestamp"].as_i64().unwrap_or(0)),
                slot: Set(0),
            };

            let _ = transactions::Entity::insert(tx_model)
                .on_conflict(
                    OnConflict::column(transactions::Column::TxSignature)
                        .do_nothing()
                        .to_owned(),
                )
                .exec(&db)
                .await;

            // 2. Логика фиксации ребер социального графа рисков
            if tx_type == "TRANSFER_OUT" && !counterparty.is_empty() {
                info!("🔥 ГРАФ ТРИГГЕР: Обнаружена связь! {} -> {}", wallet_address, counterparty);

                let existing_connection = user_connections::Entity::find()
                    .filter(user_connections::Column::SourceWallet.eq(wallet_address))
                    .filter(user_connections::Column::DestinationWallet.eq(counterparty))
                    .one(&db)
                    .await?;

                if let Some(conn) = existing_connection {
                    let mut active_conn: user_connections::ActiveModel = conn.into();
                    active_conn.total_volume_lamports = Set(active_conn.total_volume_lamports.unwrap() + amount);
                    active_conn.update(&db).await?;
                } else {
                    let new_conn = user_connections::ActiveModel {
                        id: NotSet,
                        source_wallet: Set(wallet_address.to_string()),
                        destination_wallet: Set(counterparty.to_string()),
                        total_volume_lamports: Set(amount),
                        connection_risk_weight: Set(0.85), // Вес графовой связи
                    };
                    let _ = user_connections::Entity::insert(new_conn).exec(&db).await;
                }
            }

            // Подтверждаем успешную обработку сообщения (Acknowledge)
            let _ = msg.ack().await;
        }

        // Пауза перед реконнектом сокета, чтобы не спамить брокер
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}
