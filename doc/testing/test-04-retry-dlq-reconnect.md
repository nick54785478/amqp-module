# 測試案例 04：AMQP 1.0 重試（Retry）、原生死信佇列（DLQ）與斷線重連驗證

> **對應設計文件**：[amqp-retry-dlq-reconnect-design.md](../design/amqp-retry-dlq-reconnect-design.md)  
> **實作元件**：[AmqpResilienceConfiguration.java](../../src/main/java/com/example/amqp/config/config/AmqpResilienceConfiguration.java)、[DlqTestController.java](../../src/main/java/com/example/amqp/presentation/controller/DlqTestController.java)、[DlqTestAmqpListener.java](../../src/main/java/com/example/amqp/presentation/listener/demo/DlqTestAmqpListener.java)、[AmqpMessageProducer.java](../../src/main/java/com/example/amqp/infrastructure/messaging/producer/AmqpMessageProducer.java)、[definitions.json](../../docker-compose/rabbitmq/definitions.json)、[broker.properties](../../docker-compose/artemis/broker.properties)  
> **測試前準備**：依所選 Broker 先完成 [rabbitmq-saga-topology-setup.md](./rabbitmq-saga-topology-setup.md)（RabbitMQ 4.x）或 [artemis-saga-topology-setup.md](./artemis-saga-topology-setup.md)（ActiveMQ Artemis）拓撲準備，再啟動應用程式（`.\mvnw.cmd spring-boot:run`）。

---

## 測試目標與驗證重點

| 測試場景 | 驗證機制 | 預期 AMQP 1.0 / 應用行為 |
| :--- | :--- | :--- |
| **場景 0（推薦最快實測）** | 呼叫 `POST /api/dlq-tests` 一鍵觸發消費端例外（支援 RabbitMQ 與 Artemis） | `NON_RETRYABLE` **0 次重試**立即 `REJECTED` 進 `demo.message.dlq` / `DLQ`；`RETRYABLE` 走滿 `500ms → 1s → 2s` 重試 3 次耗盡後 `REJECTED` 進 DLQ |
| **場景 1** | 未知事件進 `account.saga.queue` | 永久性錯誤 → **0 次重試**立即 `REJECTED` → 自動落入 `account.saga.dlq` |
| **場景 2** | 查無資源（`TransferNotFoundException`）與損毀 JSON（`MessageConversionException`） | 命中 `excludes` → **0 次重試**立即 `REJECTED` → 各自落入對應 DLQ，不阻塞正常訊息 |
| **場景 3** | 消費端暫時性故障重試（`RetryTemplate` + `adviceChain`） | 依 `500ms → 1s → 2s` 指數退避重試；恢復則 `ACCEPT`，耗盡則明確 `REJECT` 進 DLQ |
| **場景 4** | 發送端暫時性錯誤重試（Producer Retry）vs. `REJECTED` 不重試 | 首次逾時自動重試恢復；Broker 斷線重試耗盡回傳 `503 ProblemDetail`；`REJECTED` 0 重試立即失敗 |
| **場景 5** | ProtonJ2 斷線重連與監聽容器復原 | `docker restart amqp-rabbitmq4.x` 後免重啟 Spring Boot，自動重連並可繼續跑通正向轉帳 |

---

## 前置檢查：確認 DLX / DLQ 拓撲已就緒

啟動 Spring Boot 前，確認主佇列皆已掛載 `x-dead-letter-exchange` 與 `x-delivery-limit: 5`：

```powershell
# 若先前已存在無 DLX 的舊佇列，請先清除並以 SAGA 覆寫檔重建完整拓撲
docker compose -f docker-compose/rabbitmq/docker-compose.yml -f docker-compose/rabbitmq/docker-compose.saga.yml down -v
docker compose -f docker-compose/rabbitmq/docker-compose.yml -f docker-compose/rabbitmq/docker-compose.saga.yml up -d

# 確認 6 條 Quorum Queues 與 DLX 參數皆已生效
docker exec amqp-rabbitmq4.x rabbitmqctl list_queues name type messages consumers arguments
```

預期應看到：
- `account.saga.queue` 含 `x-dead-letter-exchange=saga.dlx`、`x-dead-letter-routing-key=account.saga.dlq`、`x-delivery-limit=5`
- `transfer.saga.reply.queue` 含 `x-dead-letter-exchange=saga.dlx`、`x-dead-letter-routing-key=transfer.saga.reply.dlq`、`x-delivery-limit=5`
- `demo.message.queue` 含 `x-dead-letter-exchange=demo.dlx`、`x-dead-letter-routing-key=demo.message.dlq`、`x-delivery-limit=5`
- 啟動 `.\mvnw.cmd spring-boot:run` 後，`demo.message.queue`、`account.saga.queue` 與 `transfer.saga.reply.queue` 的 `consumers` 均為 `1`。

> 若使用 **Apache ActiveMQ Artemis**（`AMQP_BROKER=artemis`），請確認 `demo.message.queue` 已建立且系統 `DLQ` 存在，啟動後 `demo.message.queue` 亦顯示 `CONSUMER_COUNT = 1`。

---

## 場景 0：透過 REST API（`POST /api/dlq-tests`）一鍵觸發消費端例外進 DLQ（RabbitMQ / Artemis 皆適用）

本專案內建 [DlqTestController](../../src/main/java/com/example/amqp/presentation/controller/DlqTestController.java) 與 [DlqTestAmqpListener](../../src/main/java/com/example/amqp/presentation/listener/demo/DlqTestAmqpListener.java)（訂閱 `demo.message.queue`），無需手動到 Broker 介面拼湊 JSON，直接透過 Swagger UI（`http://localhost:8080/swagger-ui.html` → **DLQ & Retry Test**）或 `curl` 即可驗證兩種失敗模式。

### 0-A：不可重試例外（`NON_RETRYABLE`）→ 0 次重試立即 `REJECTED` 進 DLQ

- **Request**（`POST http://localhost:8080/api/dlq-tests`）：
  ```json
  {
    "failureMode": "NON_RETRYABLE",
    "reason": "Simulated poison message for DLQ verification",
    "correlationId": "dlq-api-non-retry-001"
  }
  ```
- **Expected Response**（HTTP `202 Accepted`）：
  ```json
  {
    "messageId": "<uuid>",
    "correlationId": "dlq-api-non-retry-001",
    "destination": "/queues/demo.message.queue",
    "failureMode": "NON_RETRYABLE",
    "reason": "Simulated poison message for DLQ verification",
    "publishedAt": "2026-12-24T00:00:00Z"
  }
  ```
  > （切換為 `artemis` Profile 時，`destination` 會顯示為 `"demo.message.queue"`。）
- **預期日誌與 DLQ 結果**：
  1. Spring Boot Console **立即**印出 `Simulating NON_RETRYABLE consumer failure`（拋出 `IllegalArgumentException`）→ 命中 `excludes` → **0 次重試**印出 `failed after 0 retry attempt(s); rejecting message without requeue` → 送出 AMQP 1.0 **`REJECTED`**，且 `dlqTestListener-1` 維持存活（`consumer stays active`）。
  2. **RabbitMQ 4.x**：`demo.message.queue` 維持 `0`，**`demo.message.dlq` 數量 `+1`**（於 `http://localhost:15672` → `demo.message.dlq` → Get messages 可見相同 `messageId`、`reason` 與 `x-death: rejected`）。
  3. **ActiveMQ Artemis**：`demo.message.queue` 維持 `0`，**系統 `DLQ` 數量 `+1`**（於 `http://localhost:8161/console` → `DLQ` → Browse Queue 可見相同 `messageId` 與 `reason`）。

### 0-B：可重試例外（`RETRYABLE`）→ 走滿 3 次指數退避重試後 `REJECTED` 進 DLQ

- **Request**（`POST http://localhost:8080/api/dlq-tests`）：
  ```json
  {
    "failureMode": "RETRYABLE",
    "reason": "Simulated transient outage for retry and DLQ verification",
    "correlationId": "dlq-api-retry-001"
  }
  ```
- **Expected Response**（HTTP `202 Accepted`）：
  ```json
  {
    "messageId": "<uuid>",
    "correlationId": "dlq-api-retry-001",
    "destination": "/queues/demo.message.queue",
    "failureMode": "RETRYABLE",
    "reason": "Simulated transient outage for retry and DLQ verification",
    "publishedAt": "2026-12-24T00:00:10Z"
  }
  ```
- **預期日誌與 DLQ 結果**：
  1. Spring Boot Console 依序間隔約 `500ms` → `1s` → `2s` 連續執行 **4 次**（1 次首次 + 3 次重試，每次拋出 `IllegalStateException`）：
     - 3 筆 `WARN  ... AMQP consumer attempt failed (will retry if permitted by policy)`
     - 1 筆 `ERROR ... AMQP consumer retry policy exhausted after 3 retry attempt(s)`
     - 1 筆 `ERROR ... AMQP 1.0 consumer failed after 3 retry attempt(s); rejecting message without requeue`
  2. 重試耗盡後送出 AMQP 1.0 **`REJECTED`**，訊息自動落入 **`demo.message.dlq`**（RabbitMQ）或 **`DLQ`**（Artemis），且 `dlqTestListener-1` 保持存活可繼續測試。

### 0-C：無效 `failureMode` 參數驗證（邊界測試）

- **Request**（`POST http://localhost:8080/api/dlq-tests`）：
  ```json
  {
    "failureMode": "UNKNOWN_MODE"
  }
  ```
- **Expected Response**（HTTP `400 Bad Request`，RFC 9457 `ProblemDetail`）：
  ```json
  {
    "title": "Bad Request",
    "status": 400,
    "detail": "Unsupported failureMode 'UNKNOWN_MODE'; supported values: NON_RETRYABLE, RETRYABLE"
  }
  ```

---

## 場景 1：未知事件「0 次重試」直入 `account.saga.dlq`（原生 DLX 驗證）

### 步驟 1-1：往 `account.saga.queue` 投遞未知事件（二選一）

- **方式 A：透過 PowerShell `rabbitmqadmin` v2 投遞**
  ```powershell
  docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" publish message `
    --exchange "" `
    --routing-key "account.saga.queue" `
    --properties '{\"content_type\":\"application/json\",\"headers\":{\"x-event-name\":\"UnknownEvent\"}}' `
    --payload '{\"id\":\"dlq-test-001\",\"targetId\":\"ACC-TEST\",\"priority\":4,\"schemaVersion\":1,\"correlationId\":\"dlq-corr-001\",\"payload\":{\"foo\":\"bar\"},\"createdAt\":\"2026-12-22T00:00:00Z\"}'
  ```

- **方式 B：透過 RabbitMQ Management UI（`http://localhost:15672`）**
  1. 進入 **Queues and Streams → `account.saga.queue` → Publish message**。
  2. **Headers** 新增：`x-event-name` = `UnknownEvent`。
  3. **Properties** 新增：`content_type` = `application/json`。
  4. **Payload** 填入：
     ```json
     {
       "id": "dlq-test-001",
       "targetId": "ACC-TEST",
       "priority": 4,
       "schemaVersion": 1,
       "correlationId": "dlq-corr-001",
       "payload": { "foo": "bar" },
       "createdAt": "2026-12-22T00:00:00Z"
     }
     ```
  5. 點擊 **Publish message**。

### 步驟 1-2：驗證結果

1. **Spring Boot Console 日誌**：
   - 立即出現 `WARN`：`Rejecting unsupported inbound event on queue='/queues/account.saga.queue': eventName='UnknownEvent'`
   - 因為 `InboundEventDispatcher` 拋出 `AmqpRejectAndDontRequeueException`（位於 `AmqpResilienceConfiguration` 的 `excludes` 清單），**不會等待重試間隔，直接送出 AMQP 1.0 `REJECTED`**。
2. **RabbitMQ 佇列狀態**：
   ```powershell
   docker exec amqp-rabbitmq4.x rabbitmqctl list_queues name messages consumers
   ```
   - `account.saga.queue`：`messages = 0`（已消化，無阻塞）
   - `account.saga.dlq`：`messages = 1`（成功經 `saga.dlx` 路由至死信佇列）
3. **檢視死信訊息與 `x-death` 標頭**（在 RabbitMQ Management UI → `account.saga.dlq` → **Get messages**，Ack mode 選 `Nack message requeue true`）：
   - 可看到 RabbitMQ 自動附加的 `x-death` 紀錄：`reason: rejected`、`queue: account.saga.queue`、`exchange: ""`。

---

## 場景 2：領域異常與毒藥 JSON「0 次重試」直入對應 DLQ

### 2-A：查無轉帳單（`TransferNotFoundException`）→ 落入 `transfer.saga.reply.dlq`

向 `transfer.saga.reply.queue` 投遞一筆合法 `AccountDebitedEvent` 格式、但 `transferId` 不存在於 H2 的訊息：

```powershell
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" publish message `
  --exchange "" `
  --routing-key "transfer.saga.reply.queue" `
  --properties '{\"content_type\":\"application/json\",\"headers\":{\"x-event-name\":\"AccountDebitedEvent\"}}' `
  --payload '{\"id\":\"dlq-test-002\",\"targetId\":\"ACC-001\",\"priority\":4,\"schemaVersion\":1,\"correlationId\":\"saga-missing-001\",\"payload\":{\"transferId\":\"00000000-0000-0000-0000-000000000000\",\"sagaId\":\"saga-missing-001\",\"transactionId\":\"tx-999\",\"amount\":100},\"createdAt\":\"2026-12-22T00:00:00Z\"}'
```

- **預期結果**：
  - `TransferCommandService` 拋出 `TransferNotFoundException` → 命中 `excludes` → **0 次重試**立即轉拋 `AmqpRejectAndDontRequeueException`（日誌可見 `failed after 0 retry attempt(s)`）。
  - `transfer.saga.reply.queue` 維持 `0`，`transfer.saga.reply.dlq` 變為 **`1`**。

### 2-B：損毀 JSON（毒藥訊息 / `MessageConversionException`）→ 落入 `account.saga.dlq`

```powershell
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" publish message `
  --exchange "" `
  --routing-key "account.saga.queue" `
  --properties '{\"content_type\":\"application/json\",\"headers\":{\"x-event-name\":\"TransferRequestedEvent\"}}' `
  --payload '{broken-json'
```

- **預期結果**：
  - Jackson 3 反序列化失敗拋出 `MessageConversionException` → **0 次重試**立即 `REJECTED`。
  - `account.saga.queue` 維持 `0`（不會無限重投打爆 CPU），`account.saga.dlq` 數量 `+1`。
  - 緊接著執行 [test-01-transfer-happy-path.md](./test-01-transfer-happy-path.md) 仍可正常完成轉帳，證明毒藥訊息完全不影響主佇列運作。

---

## 場景 3：消費端暫時性故障重試（`RetryTemplate` + `adviceChain`）

### 3-A：離線自動化單元測試驗證（推薦主驗證方式）

由於本機 H2 記憶體資料庫極難人為製造穩定瞬斷，[AmqpResilienceConfigurationTest.java](../../src/test/java/com/example/amqp/config/config/AmqpResilienceConfigurationTest.java) 已完整覆蓋所有消費端重試分支：

```powershell
.\mvnw.cmd test "-Dtest=AmqpResilienceConfigurationTest"
```

| 測試方法 | 驗證內容 | 預期結果 |
| :--- | :--- | :--- |
| `consumerRetrySucceedsWhenTransientFailureRecoversWithinLimit` | 前 2 次拋暫時性 `IllegalStateException`、第 3 次成功 | 總執行次數 = `3`，正常回傳 `"OK"`（對應 AMQP `ACCEPT`） |
| `consumerRetryExhaustionThrowsRejectAndDontRequeueException` | 連續失敗超過 `consumerMaxRetries=2` | 總執行次數 = `3`（1 首次 + 2 重試），最終拋出 `AmqpRejectAndDontRequeueException`（對應 AMQP `REJECT` 轉 DLQ） |
| `nonRetryableDomainAndValidationExceptionsFailFastWithoutRetry` | `IllegalArgumentException`、`InvalidTransferException`、`AccountNotFoundException` | 總執行次數 = `1`（**0 次重試**），立即拋出 `AmqpRejectAndDontRequeueException` |
| `protonReconnectCustomizerAppliesIdleTimeoutAndExponentialReconnect` | `ConnectionOptionsCustomizer` 參數綁定 | `idleTimeout`、`reconnectEnabled`、`reconnectDelay`、`maxReconnectDelay`、`maxReconnectAttempts` 全部一致 |

### 3-B：如何於本機驗證真實退避日誌（選用）

若想在啟動中的應用程式 Console 親眼觀察 `500ms → 1s → 2s` 共 4 次嘗試與最終落入 DLQ，可於開發測試時臨時在任一 Handler 內對特定 `transferId` 拋出 `new IllegalStateException("Simulated transient DB timeout")`：
1. Console 會每隔 `~500ms`、`~1s`、`~2s` 依序輸出：
   - `WARN  ... AMQP consumer attempt failed (will retry if permitted by policy): Simulated transient DB timeout`（共 3 次）
   - `ERROR ... AMQP consumer retry policy exhausted after 3 retry attempt(s): Simulated transient DB timeout`
   - `ERROR ... AMQP 1.0 consumer failed after 3 retry attempt(s); rejecting message without requeue`
2. 4 次嘗試皆失敗後，訊息自動轉入對應 DLQ（驗證完畢請還原該臨時例外）。

---

## 場景 4：發送端暫時性錯誤重試（Producer Retry）

### 4-A：離線自動化驗證（逾時自動復原 vs. `REJECTED` 0 重試）

```powershell
.\mvnw.cmd test "-Dtest=MessagePublisherAdapterTest#producerRetryRecoversFromTransientTimeoutButDoesNotRetryRejected"
```

- **預期結果**：
  - 第 1 次模擬 Broker Settlement 逾時、第 2 次回覆 Accepted → 發送端自動重試成功（共呼叫底層 `send()` 2 次）。
  - 模擬 Broker 回覆 `REJECTED`（`AmqpClientNackReceivedException`）→ **不重試**，共呼叫 1 次即拋出 `MessagePublishException`。

### 4-B：本機 RabbitMQ 斷線實測（觀察重試後回傳 `503 ProblemDetail`）

1. 保持 Spring Boot 運行，暫停 RabbitMQ 容器：
   ```powershell
   docker stop amqp-rabbitmq4.x
   ```
2. 呼叫 `POST http://localhost:8080/api/accounts`（建立 `USER-RETRY-1`）：
   ```json
   {
     "customerId": "USER-RETRY-1",
     "ownerName": "RetryCheck",
     "initialBalance": 1000
   }
   ```
3. **預期結果**：
   - Spring Boot Console 依 `app.amqp.retry.producer-max-retries: 2`（`300ms → 600ms`）輸出 `AMQP producer attempt failed` 與 `retry policy exhausted`。
   - API 回傳 **HTTP `503 Service Unavailable`**（RFC 9457 `ProblemDetail`，含 `title: "AMQP Publish Failed"`、`messageId` 與底層連線失敗原因）。
4. 測試完畢後啟動 RabbitMQ：
   ```powershell
   docker start amqp-rabbitmq4.x
   ```

---

## 場景 5：Apache Qpid ProtonJ2 斷線自動重連與監聽器復原

### 步驟 5-1：模擬 Broker 重啟（不重啟 Spring Boot）

在 Spring Boot 持續運行期間執行：

```powershell
docker restart amqp-rabbitmq4.x
```

### 步驟 5-2：觀察重連日誌與恢復後業務驗證

1. **Spring Boot Console 日誌**（約數秒內依序出現）：
   - `WARN  ... AMQP 1.0 connection interrupted; waiting for reconnect (...)`
   - `INFO  ... AMQP 1.0 connection re-established to localhost:5672`
2. **RabbitMQ 連線與消費者確認**：
   ```powershell
   docker exec amqp-rabbitmq4.x rabbitmqctl list_queues name messages consumers
   ```
   - `account.saga.queue` 與 `transfer.saga.reply.queue` 皆自動恢復 `consumers = 1`（無需手動重啟應用程式）。
3. **業務端到端驗證**：
   - 直接依 [test-01-transfer-happy-path.md](./test-01-transfer-happy-path.md) 建立新帳號（例如 `USER-A9`、`USER-B9`）並發起轉帳。
   - `GET /api/transfers/{transferId}` 狀態順利推進至 **`COMPLETED`**，證明發送端與消費端 Link 均已完全復原。

---

## 測試後清理 DLQ 殘留訊息（選用）

```powershell
foreach ($q in @("demo.message.dlq", "account.saga.dlq", "transfer.saga.reply.dlq")) {
    docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues purge --name $q
}
```

---

## 通過準則檢核表

- [ ] **場景 0**：呼叫 `POST /api/dlq-tests` 驗證 `NON_RETRYABLE`（0 次重試）與 `RETRYABLE`（3 次退避重試後）皆能透過 AMQP 1.0 `REJECTED` 落入 `demo.message.dlq`（RabbitMQ）或系統 `DLQ`（Artemis），且 `dlqTestListener` 保持存活；無效模式回傳 `400`。
- [ ] **場景 1**：未知事件 `UnknownEvent` 0 次重試直接落入 `account.saga.dlq`，且含 `x-death`（`reason: rejected`）。
- [ ] **場景 2**：`TransferNotFoundException` 0 次重試落入 `transfer.saga.reply.dlq`；損毀 JSON 0 次重試落入 `account.saga.dlq` 且不阻塞後續正常訊息。
- [ ] **場景 3**：`AmqpResilienceConfigurationTest` 全部通過，確認暫時性錯誤可重試恢復、耗盡轉拋 `AmqpRejectAndDontRequeueException`、永久性錯誤 0 次重試。
- [ ] **場景 4**：`MessagePublisherAdapterTest` 通過，確認發送端逾時可重試復原、`REJECTED` 0 次重試；Broker 關閉時重試後回傳 `503 ProblemDetail`。
- [ ] **場景 5**：`docker restart amqp-rabbitmq4.x` 後免重啟 Spring Boot，Console 印出 `re-established`，監聽器恢復 `consumers = 1` 且可正常完成新轉帳。
