# credox-collector (Resilient Idempotent Ledger Indexer)

A production-grade background worker designed to consume raw Web3 transactions and persist them reliably.

### Key Features:
* **Resilient Pull Consumer**: Engineered via `async-nats` JetStream pull options, completely bulletproofed against gRPC timeouts (`MissingHeartbeat`) and network packet losses.
* **Auto-Reconnection Loop**: Real-time network stream listener that re-establishes broken gRPC channels in 200ms.
* **Idempotent Storage Ingestion**: Leverages SeaORM over PostgreSQL to perform `ON CONFLICT DO NOTHING` state updates, avoiding sequence duplicates.
* **Graph Trigger Mapping**: Detects `TRANSFER_OUT` patterns to dynamically map real-time nodes inside the entity relational database.
