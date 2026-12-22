# 測試案例 01：正向轉帳成功流程（Happy Path）

> **對應設計文件**：[01-transfer-happy-path.md](../design/saga-flows/01-transfer-happy-path.md)  
> **測試前準備**：請先依 [rabbitmq-saga-topology-setup.md](./rabbitmq-saga-topology-setup.md) 啟動 RabbitMQ 並建立拓撲，再執行 `.\mvnw.cmd spring-boot:run` 啟動服務（Base URL：`http://localhost:8080`，Swagger UI：`http://localhost:8080/swagger-ui.html`）。  
> **測試帳號隔離**：本案例使用 `USER-A1` 與 `USER-B1`，可與其他測試案例於同一次啟動內連續執行不衝突。

---

## 測試目標與驗證重點

- 驗證 `Transfer` 與 `Account` 透過 AMQP 1.0 非同步完成「扣款 → 入帳 → 完成」完整正向路徑。
- 驗證雙方餘額正確加減（`USER-A1: 10000 → 7000`，`USER-B1: 1000 → 4000`）。
- 驗證 `event_logs` 依序記錄 **5 筆**關聯事件，且 `priority` 皆為常規 `4`。

---

## 步驟 1：建立轉出帳戶（`USER-A1`）

- **Endpoint**：`POST /api/accounts`
- **Request Data**：
  ```json
  {
    "customerId": "USER-A1",
    "ownerName": "Alice",
    "initialBalance": 10000
  }
  ```
- **預期 Response**（HTTP `201 Created`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-A1",
    "ownerName": "Alice",
    "balance": 10000,
    "status": "ACTIVE",
    "createdAt": "2026-12-22T00:00:00Z",
    "updatedAt": "2026-12-22T00:00:00Z"
  }
  ```

---

## 步驟 2：建立轉入帳戶（`USER-B1`）

- **Endpoint**：`POST /api/accounts`
- **Request Data**：
  ```json
  {
    "customerId": "USER-B1",
    "ownerName": "Bob",
    "initialBalance": 1000
  }
  ```
- **預期 Response**（HTTP `201 Created`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-B1",
    "ownerName": "Bob",
    "balance": 1000,
    "status": "ACTIVE",
    "createdAt": "2026-12-22T00:00:01Z",
    "updatedAt": "2026-12-22T00:00:01Z"
  }
  ```

---

## 步驟 3：發起轉帳（啟動 SAGA）

- **Endpoint**：`POST /api/transfers`
- **Request Data**：
  ```json
  {
    "fromCustomerId": "USER-A1",
    "toCustomerId": "USER-B1",
    "amount": 3000
  }
  ```
- **預期同步 Response**（HTTP `201 Created`；記下回傳的 `transferId` 與 `sagaId` 供後續驗證）：
  ```json
  {
    "transferId": "<transferId>",
    "sagaId": "<sagaId>",
    "fromCustomerId": "USER-A1",
    "toCustomerId": "USER-B1",
    "amount": 3000,
    "status": "PENDING",
    "debitTransactionId": null,
    "creditTransactionId": null,
    "failureReason": null,
    "createdAt": "2026-12-22T00:00:02Z",
    "updatedAt": "2026-12-22T00:00:02Z"
  }
  ```

---

## 步驟 4：驗證轉帳最終狀態

> 等待約 0.5–1 秒讓 AMQP 1.0 非同步監聽器完成串接後呼叫查詢。

- **Endpoint**：`GET /api/transfers/{transferId}`
- **Request Data**：無 Body（Path 變數填入步驟 3 取得之 `transferId`）
- **預期 Response**（HTTP `200 OK`）：
  ```json
  {
    "transferId": "<transferId>",
    "sagaId": "<sagaId>",
    "fromCustomerId": "USER-A1",
    "toCustomerId": "USER-B1",
    "amount": 3000,
    "status": "COMPLETED",
    "debitTransactionId": "<UUID-debit-tx>",
    "creditTransactionId": "<UUID-credit-tx>",
    "failureReason": null,
    "createdAt": "2026-12-22T00:00:02Z",
    "updatedAt": "2026-12-22T00:00:02.150Z"
  }
  ```

---

## 步驟 5：驗證雙方帳戶最終餘額

### 5-1. 查詢轉出帳戶 `USER-A1`
- **Endpoint**：`GET /api/accounts/customer/USER-A1`
- **預期 Response**（HTTP `200 OK`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-A1",
    "ownerName": "Alice",
    "balance": 7000,
    "status": "ACTIVE",
    "createdAt": "2026-12-22T00:00:00Z",
    "updatedAt": "2026-12-22T00:00:02.050Z"
  }
  ```

### 5-2. 查詢轉入帳戶 `USER-B1`
- **Endpoint**：`GET /api/accounts/customer/USER-B1`
- **預期 Response**（HTTP `200 OK`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-B1",
    "ownerName": "Bob",
    "balance": 4000,
    "status": "ACTIVE",
    "createdAt": "2026-12-22T00:00:01Z",
    "updatedAt": "2026-12-22T00:00:02.100Z"
  }
  ```

---

## 步驟 6：驗證 `event_logs` 完整事件時間軸

- **Endpoint**：`GET /api/event-logs/correlation/{sagaId}`（填入步驟 3 取得之 `sagaId`）
- **預期 Response**（HTTP `200 OK`，依 `sequenceNo` 遞增共 **5 筆**）：
  ```json
  [
    {
      "sequenceNo": 3,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<transferId>",
      "eventName": "TransferRequestedEvent",
      "destination": "/exchanges/transfer.topic/transfer.requested",
      "priority": 4,
      "payload": "{\"eventId\":\"...\",\"transferId\":\"<transferId>\",\"sagaId\":\"<sagaId>\",\"fromCustomerId\":\"USER-A1\",\"toCustomerId\":\"USER-B1\",\"amount\":3000,\"occurredAt\":\"...\"}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 4,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<USER-A1 accountId>",
      "eventName": "AccountDebitedEvent",
      "destination": "/exchanges/account.topic/account.debited",
      "priority": 4,
      "payload": "{\"eventId\":\"...\",\"accountId\":\"...\",\"customerId\":\"USER-A1\",\"transferId\":\"<transferId>\",\"sagaId\":\"<sagaId>\",\"transactionId\":\"<UUID-debit-tx>\",\"amount\":3000,\"remainingBalance\":7000,\"occurredAt\":\"...\"}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 5,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<transferId>",
      "eventName": "TransferDebitedEvent",
      "destination": "/exchanges/transfer.topic/transfer.debited",
      "priority": 4,
      "payload": "{\"eventId\":\"...\",\"transferId\":\"<transferId>\",\"sagaId\":\"<sagaId>\",\"toCustomerId\":\"USER-B1\",\"debitTransactionId\":\"<UUID-debit-tx>\",\"amount\":3000,\"occurredAt\":\"...\"}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 6,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<USER-B1 accountId>",
      "eventName": "AccountCreditedEvent",
      "destination": "/exchanges/account.topic/account.credited",
      "priority": 4,
      "payload": "{\"eventId\":\"...\",\"accountId\":\"...\",\"customerId\":\"USER-B1\",\"transferId\":\"<transferId>\",\"sagaId\":\"<sagaId>\",\"transactionId\":\"<UUID-credit-tx>\",\"amount\":3000,\"updatedBalance\":4000,\"occurredAt\":\"...\"}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 7,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<transferId>",
      "eventName": "TransferCompletedEvent",
      "destination": "/exchanges/transfer.topic/transfer.completed",
      "priority": 4,
      "payload": "{\"eventId\":\"...\",\"transferId\":\"<transferId>\",\"sagaId\":\"<sagaId>\",\"creditTransactionId\":\"<UUID-credit-tx>\",\"occurredAt\":\"...\"}",
      "occurredAt": "...",
      "recordedAt": "..."
    }
  ]
  ```

### 事件時間軸說明

| 順序 (`seq`) | 事件名稱 (`eventName`) | 發出方 (Aggregate) | 發送路由 (`destination`) | 消費佇列 / 接手動作 | 業務意義與狀態變化 |
| :---: | :--- | :--- | :--- | :--- | :--- |
| **1 (`#3`)** | **`TransferRequestedEvent`** | `Transfer` | `/exchanges/transfer.topic/transfer.requested` | `account.saga.queue` (`AccountSagaAmqpListener`) | **發起轉帳請求**：呼叫 `POST /api/transfers` 建立狀態為 `PENDING` 的轉帳單，通知帳戶端對 `USER-A1` 扣款 `3000`。 |
| **2 (`#4`)** | **`AccountDebitedEvent`** | `Account` (`USER-A1`) | `/exchanges/account.topic/account.debited` | `transfer.saga.reply.queue` (`TransferSagaReplyAmqpListener`) | **轉出帳戶扣款成功**：`USER-A1` 扣款 `3000`（餘額 `10000 → 7000`）並寫入扣款交易明細（`debitTransactionId`），回報給轉帳編排端。 |
| **3 (`#5`)** | **`TransferDebitedEvent`** | `Transfer` | `/exchanges/transfer.topic/transfer.debited` | `account.saga.queue` (`AccountSagaAmqpListener`) | **進入已扣款階段**：轉帳單狀態推進為 `DEBITED`（記錄 `debitTransactionId`），接著通知帳戶端對 `USER-B1` 入帳 `3000`。 |
| **4 (`#6`)** | **`AccountCreditedEvent`** | `Account` (`USER-B1`) | `/exchanges/account.topic/account.credited` | `transfer.saga.reply.queue` (`TransferSagaReplyAmqpListener`) | **轉入帳戶入帳成功**：`USER-B1` 入帳 `3000`（餘額 `1000 → 4000`）並寫入入帳交易明細（`creditTransactionId`），回報給轉帳編排端。 |
| **5 (`#7`)** | **`TransferCompletedEvent`** | `Transfer` | `/exchanges/transfer.topic/transfer.completed` | 無固定訂閱者（終態廣播事件） | **轉帳交易完成**：轉帳單狀態推進為最終態 `COMPLETED`（記錄 `creditTransactionId`），對外廣播交易完成供未來通知／報表等下游服務訂閱。 |

> **補充**：`sequenceNo` 從 `3` 開始，是因為步驟 1、2 建立 `USER-A1` 與 `USER-B1` 時已寫入第 `1`、`2` 筆 `AccountCreatedEvent`（不屬於該筆 `sagaId` 的關聯鏈路）。

---

## 通過準則檢核表

- [ ] `GET /api/transfers/{transferId}`：`status == "COMPLETED"`，且 `debitTransactionId` 與 `creditTransactionId` 均已填入。
- [ ] `USER-A1` 餘額為 `7000`、`USER-B1` 餘額為 `4000`。
- [ ] `GET /api/event-logs/correlation/{sagaId}` 精準回傳 5 筆事件，順序與路由完全一致，且 `priority` 全為 `4`。
