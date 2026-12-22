# 測試案例 03：轉出帳戶餘額不足 → 快速失敗流程（Fast-Fail Path）

> **對應設計文件**：[03-transfer-insufficient-balance.md](../design/saga-flows/03-transfer-insufficient-balance.md)  
> **測試前準備**：請先依 [rabbitmq-saga-topology-setup.md](./rabbitmq-saga-topology-setup.md) 完成 RabbitMQ 拓撲並啟動服務（`http://localhost:8080/swagger-ui.html`）。  
> **測試帳號隔離**：本案例使用 `USER-A3` 與 `USER-B3`。

---

## 測試目標與驗證重點

- 驗證轉出帳戶餘額不足時，第一步即被 `Account` 領域規則攔截，不扣款亦不觸發補償流程。
- 驗證 `Transfer` 直接由 `PENDING → FAILED`（`debitTransactionId == null`）。
- 驗證 `event_logs` 僅記錄 **3 筆**事件，且 `AccountDebitFailedEvent` 優先級為 **`9`**。

---

## 步驟 1：建立低餘額轉出帳戶（`USER-A3`）與轉入帳戶（`USER-B3`）

### 1-1. 建立 `USER-A3`（僅 1,000 元）
- **Endpoint**：`POST /api/accounts`
- **Request Data**：
  ```json
  {
    "customerId": "USER-A3",
    "ownerName": "Alice-Low",
    "initialBalance": 1000
  }
  ```
- **預期 Response**（HTTP `201 Created`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-A3",
    "ownerName": "Alice-Low",
    "balance": 1000,
    "status": "ACTIVE",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

### 1-2. 建立 `USER-B3`
- **Endpoint**：`POST /api/accounts`
- **Request Data**：
  ```json
  {
    "customerId": "USER-B3",
    "ownerName": "Bob-Low",
    "initialBalance": 500
  }
  ```
- **預期 Response**（HTTP `201 Created`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-B3",
    "ownerName": "Bob-Low",
    "balance": 500,
    "status": "ACTIVE",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

---

## 步驟 2：發起超過餘額的轉帳（5,000 > 1,000）

- **Endpoint**：`POST /api/transfers`
- **Request Data**：
  ```json
  {
    "fromCustomerId": "USER-A3",
    "toCustomerId": "USER-B3",
    "amount": 5000
  }
  ```
- **預期同步 Response**（HTTP `201 Created`；記下 `transferId` 與 `sagaId`）：
  ```json
  {
    "transferId": "<transferId>",
    "sagaId": "<sagaId>",
    "fromCustomerId": "USER-A3",
    "toCustomerId": "USER-B3",
    "amount": 5000,
    "status": "PENDING",
    "debitTransactionId": null,
    "creditTransactionId": null,
    "failureReason": null,
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

---

## 步驟 3：驗證轉帳直接失敗（未扣款）

- **Endpoint**：`GET /api/transfers/{transferId}`
- **預期 Response**（HTTP `200 OK`）：
  ```json
  {
    "transferId": "<transferId>",
    "sagaId": "<sagaId>",
    "fromCustomerId": "USER-A3",
    "toCustomerId": "USER-B3",
    "amount": 5000,
    "status": "FAILED",
    "debitTransactionId": null,
    "creditTransactionId": null,
    "failureReason": "Insufficient balance for customerId=USER-A3 (requested=5000, available=1000)",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

---

## 步驟 4：驗證雙方帳戶餘額均未變動

### 4-1. 查詢 `USER-A3`
- **Endpoint**：`GET /api/accounts/customer/USER-A3`
- **預期 Response**（HTTP `200 OK`，維持 `1000`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-A3",
    "ownerName": "Alice-Low",
    "balance": 1000,
    "status": "ACTIVE",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

### 4-2. 查詢 `USER-B3`
- **Endpoint**：`GET /api/accounts/customer/USER-B3`
- **預期 Response**（HTTP `200 OK`，維持 `500`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-B3",
    "ownerName": "Bob-Low",
    "balance": 500,
    "status": "ACTIVE",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

---

## 步驟 5：驗證 `event_logs` 快速失敗時間軸（僅 3 筆）

- **Endpoint**：`GET /api/event-logs/correlation/{sagaId}`
- **預期 Response**（HTTP `200 OK`，依 `sequenceNo` 遞增共 **3 筆**，優先級依序為 **`4, 9, 4`**）：
  ```json
  [
    {
      "sequenceNo": 19,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<transferId>",
      "eventName": "TransferRequestedEvent",
      "destination": "/exchanges/transfer.topic/transfer.requested",
      "priority": 4,
      "payload": "{...\"fromCustomerId\":\"USER-A3\",\"toCustomerId\":\"USER-B3\",\"amount\":5000...}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 20,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<USER-A3 accountId>",
      "eventName": "AccountDebitFailedEvent",
      "destination": "/exchanges/account.topic/account.debit.failed",
      "priority": 9,
      "payload": "{...\"customerId\":\"USER-A3\",\"amount\":5000,\"reason\":\"Insufficient balance for customerId=USER-A3 (requested=5000, available=1000)\"...}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 21,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<transferId>",
      "eventName": "TransferFailedEvent",
      "destination": "/exchanges/transfer.topic/transfer.failed",
      "priority": 4,
      "payload": "{...\"transferId\":\"<transferId>\",\"reason\":\"Insufficient balance for customerId=USER-A3 (requested=5000, available=1000)\"...}",
      "occurredAt": "...",
      "recordedAt": "..."
    }
  ]
  ```

### 事件時間軸說明

| 順序 (`seq`) | 事件名稱 (`eventName`) | 發出方 (Aggregate) | 優先級 | 發送路由 (`destination`) | 消費佇列 / 接手動作 | 業務意義與狀態變化 |
| :---: | :--- | :--- | :---: | :--- | :--- | :--- |
| **1 (`#19`)** | **`TransferRequestedEvent`** | `Transfer` | `4` | `/exchanges/transfer.topic/transfer.requested` | `account.saga.queue` (`AccountSagaAmqpListener`) | **發起轉帳請求**：呼叫 `POST /api/transfers` 建立狀態為 `PENDING` 的轉帳單，通知帳戶端對 `USER-A3` 扣款 `5000`。 |
| **2 (`#20`)** | **`AccountDebitFailedEvent`** | `Account` (`USER-A3`) | **`9`** | `/exchanges/account.topic/account.debit.failed` | `transfer.saga.reply.queue` (`TransferSagaReplyAmqpListener`) | **轉出帳戶扣款失敗（高優先級）**：因 `USER-A3` 可用餘額 `1000` 不足 `5000`，未發生任何扣款，直接以 Priority `9` 回報失敗原因。 |
| **3 (`#21`)** | **`TransferFailedEvent`** | `Transfer` | `4` | `/exchanges/transfer.topic/transfer.failed` | 無固定訂閱者（終態廣播事件） | **轉帳快速失敗（免補償）**：因尚未實際扣款（`debitTransactionId == null`），轉帳單不經 `COMPENSATING` 直接收斂為 `FAILED` 並廣播。 |

> **補充**：若緊接在案例 01、02 之後連續執行，步驟 1 建立 `USER-A3`、`USER-B3` 會寫入 `#17`、`#18` 兩筆 `AccountCreatedEvent`，因此本筆轉帳的 `sequenceNo` 會從 `#19` 開始。

---

## 附錄：常見邊界輸入負向驗證（RFC 9457 `ProblemDetail`）

### A. 同帳戶自轉（`400 Bad Request`）
- **Endpoint**：`POST /api/transfers`
- **Request Data**：
  ```json
  {
    "fromCustomerId": "USER-A3",
    "toCustomerId": "USER-A3",
    "amount": 100
  }
  ```
- **預期 Response**（HTTP `400 Bad Request`）：
  ```json
  {
    "type": "about:blank",
    "title": "Invalid Request",
    "status": 400,
    "detail": "fromCustomerId and toCustomerId must not be the same",
    "instance": "/api/transfers"
  }
  ```

### B. 查詢不存在的帳戶（`404 Not Found`）
- **Endpoint**：`GET /api/accounts/customer/NOT-EXIST`
- **預期 Response**（HTTP `404 Not Found`）：
  ```json
  {
    "type": "about:blank",
    "title": "Resource Not Found",
    "status": 404,
    "detail": "Account not found for customerId: NOT-EXIST",
    "instance": "/api/accounts/customer/NOT-EXIST"
  }
  ```

---

## 通過準則檢核表

- [ ] `GET /api/transfers/{transferId}`：`status == "FAILED"` 且 `debitTransactionId == null`。
- [ ] `USER-A3` 維持 `1000`、`USER-B3` 維持 `500`。
- [ ] `GET /api/event-logs/correlation/{sagaId}` 僅回傳 3 筆事件（未出現 `TransferCompensationStartedEvent` 或 `AccountRefundedEvent`），優先級依序為 `[4, 9, 4]`。
