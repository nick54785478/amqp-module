# 測試前準備：RabbitMQ 4.x 手動 Docker 指令建立轉帳 SAGA 拓撲指南

> **適用對象**：準備進行精簡轉帳 SAGA（`Transfer` + `Account`）端到端測試與原生 DLQ 驗證之開發與測試人員  
> **目標容器**：`amqp-rabbitmq4.x`（`rabbitmq:4-management`，內建 `rabbitmqadmin` v2 與 `rabbitmqctl`）  
> **完整拓撲規模**：**4 個 Exchanges（2 Topic + 2 Direct DLX）、6 個 Quorum Queues（3 主佇列 + 3 DLQ）、11 條 Bindings**  
> **搭配閱讀**：[saga-domain-event-example.md](../design/saga-domain-event-example.md)｜[amqp-retry-dlq-reconnect-design.md](../design/amqp-retry-dlq-reconnect-design.md)｜[各 SAGA 流程拆解與拓撲對照總覽](../design/saga-flows/README.md)｜[docker-compose.yml](../../docker-compose/rabbitmq/docker-compose.yml)

---

## 1. 啟動容器（二選一：純淨空白手動建置 vs. 覆寫檔自動帶入完整拓撲）

本專案採用雙檔分離設計，完全不會有環境變數殘留誤載入的問題：

> [!IMPORTANT]
> **更新既有佇列參數提醒**：RabbitMQ 不允許直接修改已存在 Queue 的 `x-dead-letter-exchange` 或 `x-delivery-limit` 參數（會回報 `PRECONDITION_FAILED`）。若您先前已建立過無 DLX 的舊佇列，請先執行 `down -v` 清除舊狀態後再重新啟動。

### 方式 1：純淨空白啟動，再手動建置拓撲（PowerShell / CMD / bash 通用）
直接啟動 [docker-compose.yml](../../docker-compose/rabbitmq/docker-compose.yml)，僅保留預設 `guest`/`guest` 帳號與 `/` 權限，**不預建任何業務 Exchange / Queue / Binding**，接著執行 [第 2 節](#2-手動執行-docker-指令建立完整拓撲)：

```powershell
docker compose -f docker-compose/rabbitmq/docker-compose.yml down -v
docker compose -f docker-compose/rabbitmq/docker-compose.yml up -d
```

### 方式 2：`docker compose up -d` 搭配覆寫檔自動帶入完整拓撲（一鍵建置）
疊加 [docker-compose.saga.yml](../../docker-compose/rabbitmq/docker-compose.saga.yml)，自動匯入 [definitions.json](../../docker-compose/rabbitmq/definitions.json) 建好全部 Exchanges / Queues（含 DLX 與 `x-delivery-limit: 5`）/ Bindings，完成後可直接跳至 [第 3 節](#3-測試前驗證清單pre-test-verification)：

```powershell
docker compose -f docker-compose/rabbitmq/docker-compose.yml -f docker-compose/rabbitmq/docker-compose.saga.yml down -v
docker compose -f docker-compose/rabbitmq/docker-compose.yml -f docker-compose/rabbitmq/docker-compose.saga.yml up -d
```

確認容器健康且內建 `rabbitmqadmin` v2 就緒：

```powershell
docker ps --filter "name=amqp-rabbitmq4.x"
docker exec amqp-rabbitmq4.x rabbitmqadmin --version
```

---

## 2. 手動執行 Docker 指令建立完整拓撲

> [!NOTE]
> `rabbitmq:4-management` 內建的是新版 **`rabbitmqadmin` v2**（Rust 原生執行檔）：
> - 連線與驗證參數必須寫在子命令之前，且使用長參數 **`--username` / `--password` / `--vhost`**（**不支援**舊版 v1 的短參數 `-u` / `-p`）。
> - 在 Windows PowerShell 5.1 中呼叫 `docker exec` 傳遞 `--arguments` JSON 時，需使用跳脫雙引號（`\"`）以避免外部行程吃掉引號。

### 步驟 1：建立 4 個 Exchanges（2 個 Topic + 2 個 Direct DLX）

```powershell
# 業務領域事件 Topic Exchanges
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" exchanges declare --name "transfer.topic" --type "topic" --durable true
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" exchanges declare --name "account.topic" --type "topic" --durable true

# 死信交換機（Dead-Letter Exchanges）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" exchanges declare --name "saga.dlx" --type "direct" --durable true
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" exchanges declare --name "demo.dlx" --type "direct" --durable true
```

### 步驟 2：建立 6 個 Quorum Queues（3 個 DLQ + 3 個主佇列）

```powershell
# 2-1. 死信佇列（DLQ）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "demo.message.dlq" --type "quorum" --durable true --auto-delete false
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "account.saga.dlq" --type "quorum" --durable true --auto-delete false
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "transfer.saga.reply.dlq" --type "quorum" --durable true --auto-delete false

# 2-2. 主佇列（掛載原生 DLX 與 x-delivery-limit=5 保底上限）
# 預設 BaseEvent 測試佇列（對應 application.yml 的 app.amqp.destination）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "demo.message.queue" --type "quorum" --durable true --auto-delete false --arguments '{\"x-dead-letter-exchange\":\"demo.dlx\",\"x-dead-letter-routing-key\":\"demo.message.dlq\",\"x-delivery-limit\":5}'

# AccountSagaAmqpListener 消費佇列（處理扣款、入帳、補償退款）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "account.saga.queue" --type "quorum" --durable true --auto-delete false --arguments '{\"x-dead-letter-exchange\":\"saga.dlx\",\"x-dead-letter-routing-key\":\"account.saga.dlq\",\"x-delivery-limit\":5}'

# TransferSagaReplyAmqpListener 消費佇列（接收帳戶回覆並推進 Transfer 狀態機）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "transfer.saga.reply.queue" --type "quorum" --durable true --auto-delete false --arguments '{\"x-dead-letter-exchange\":\"saga.dlx\",\"x-dead-letter-routing-key\":\"transfer.saga.reply.dlq\",\"x-delivery-limit\":5}'
```

### 步驟 3：建立 11 條 Bindings（8 條 SAGA + 3 條 DLQ）

> [!IMPORTANT]
> **`transfer.saga.reply.queue` 切勿綁定 `account.#`！**  
> 建立帳戶（`POST /api/accounts`）會發布 `AccountCreatedEvent`（路由鍵 `account.created`），該事件不屬於轉帳 SAGA 回覆；若誤綁 `account.#`，會導致 `TransferSagaReplyAmqpListener` 拒收並進入 `transfer.saga.reply.dlq`。請精準只綁定以下 5 條 `account.*` 回覆路由鍵。

```powershell
# 3-1. transfer.topic -> account.saga.queue（3 條：扣款、入帳、補償退款）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "transfer.topic" --destination-type "queue" --destination "account.saga.queue" --routing-key "transfer.requested"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "transfer.topic" --destination-type "queue" --destination "account.saga.queue" --routing-key "transfer.debited"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "transfer.topic" --destination-type "queue" --destination "account.saga.queue" --routing-key "transfer.compensation.started"

# 3-2. account.topic -> transfer.saga.reply.queue（精準 5 條，不含 account.created）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "account.topic" --destination-type "queue" --destination "transfer.saga.reply.queue" --routing-key "account.debited"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "account.topic" --destination-type "queue" --destination "transfer.saga.reply.queue" --routing-key "account.debit.failed"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "account.topic" --destination-type "queue" --destination "transfer.saga.reply.queue" --routing-key "account.credited"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "account.topic" --destination-type "queue" --destination "transfer.saga.reply.queue" --routing-key "account.credit.failed"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "account.topic" --destination-type "queue" --destination "transfer.saga.reply.queue" --routing-key "account.refunded"

# 3-3. DLX -> DLQ（3 條死信路由）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "demo.dlx" --destination-type "queue" --destination "demo.message.dlq" --routing-key "demo.message.dlq"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "saga.dlx" --destination-type "queue" --destination "account.saga.dlq" --routing-key "account.saga.dlq"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "saga.dlx" --destination-type "queue" --destination "transfer.saga.reply.dlq" --routing-key "transfer.saga.reply.dlq"
```

---

## 3. 測試前驗證清單（Pre-Test Verification）

啟動 Spring Boot（`.\mvnw.cmd spring-boot:run`）前，核對拓撲狀態：

```powershell
docker exec amqp-rabbitmq4.x rabbitmqctl list_exchanges name type durable
docker exec amqp-rabbitmq4.x rabbitmqctl list_queues name type messages consumers arguments
docker exec amqp-rabbitmq4.x rabbitmqctl list_bindings source_name destination_name routing_key
```

### 預期 Binding 核對表（共 11 條自訂 Binding）

| Source Exchange | Destination Queue | Routing Key |
| :--- | :--- | :--- |
| `transfer.topic` | `account.saga.queue` | `transfer.requested`、`transfer.debited`、`transfer.compensation.started` |
| `account.topic` | `transfer.saga.reply.queue` | `account.debited`、`account.debit.failed`、`account.credited`、`account.credit.failed`、`account.refunded` |
| `demo.dlx` | `demo.message.dlq` | `demo.message.dlq` |
| `saga.dlx` | `account.saga.dlq` | `account.saga.dlq` |
| `saga.dlx` | `transfer.saga.reply.dlq` | `transfer.saga.reply.dlq` |

---

## 4. 重測前清空佇列殘留訊息（選用）

```powershell
foreach ($q in @(
    "demo.message.queue", "demo.message.dlq",
    "account.saga.queue", "account.saga.dlq",
    "transfer.saga.reply.queue", "transfer.saga.reply.dlq"
)) {
    docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues purge --name $q
}
```

---

## 5. 測試後驗證：檢視 `event_logs` 事件歷程與 DLQ 行為

啟動 Spring Boot（`.\mvnw.cmd spring-boot:run`）並依 [saga-domain-event-example.md](../design/saga-domain-event-example.md) 執行轉帳測試後，可透過以下方式驗證：

1. **Swagger UI**（`http://localhost:8080/swagger-ui.html`）：
   - `GET /api/event-logs`：檢視全系統所有領域事件歷程。
   - `GET /api/event-logs/correlation/{correlationId}`：代入該筆轉帳回傳的 `sagaId`，檢視單筆轉帳從發起、扣款、入帳／補償退款到結束的完整時間軸與優先級（正向 5 筆、凍結補償 7 筆、餘額不足 3 筆）。
2. **H2 Console**（`http://localhost:8080/h2-console`，JDBC URL：`jdbc:h2:mem:testdb`，User：`sa`，密碼留空）：
   ```sql
   SELECT ID, CORRELATION_ID, EVENT_NAME, PRIORITY, DESTINATION, OCCURRED_AT
   FROM EVENT_LOGS
   ORDER BY ID;
   ```
3. **驗證原生 DLQ（選用）**：
   - 透過 RabbitMQ Management UI（`http://localhost:15672`）往 `account.saga.queue` 手動 Publish 一筆帶未知 `x-event-name: UnknownEvent` 的訊息。
   - 觀察應用日誌：`InboundEventDispatcher` 拋出 `IllegalArgumentException` → 方案 A 判定為不可重試異常，**0 次重試立即回傳 AMQP 1.0 `REJECTED`** → 訊息自動落入 `account.saga.dlq`，原佇列不阻塞。

---

## 6. 對應 API 端到端測試案例清單

拓撲準備與驗證完成後，請依序執行以下三份含完整 Request / Response Data 的測試案例文件：

1. [test-01-transfer-happy-path.md](./test-01-transfer-happy-path.md) — 正向轉帳成功（5 筆 `event_logs`）
2. [test-02-transfer-compensation-refund.md](./test-02-transfer-compensation-refund.md) — 轉入帳戶凍結 → 高優先級補償退款（7 筆 `event_logs`，含 Priority `9`）
3. [test-03-transfer-insufficient-balance.md](./test-03-transfer-insufficient-balance.md) — 轉出餘額不足快速失敗（3 筆 `event_logs` + `400`/`404` 邊界驗證）
4. [test-04-retry-dlq-reconnect.md](./test-04-retry-dlq-reconnect.md) — Retry、原生 DLQ 與 ProtonJ2 斷線重連驗證
