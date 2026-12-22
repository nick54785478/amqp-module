# 測試案例 02：轉入帳戶凍結 → 高優先級補償退款流程（Compensation Path）

> **對應設計文件**：[02-transfer-compensation-refund.md](../design/saga-flows/02-transfer-compensation-refund.md)  
> **測試前準備**：請先依 [rabbitmq-saga-topology-setup.md](./rabbitmq-saga-topology-setup.md) 完成 RabbitMQ 拓撲並啟動服務（`http://localhost:8080/swagger-ui.html`）。  
> **測試帳號隔離**：本案例使用 `USER-A2` 與 `USER-B2`。

---

## 測試目標與驗證重點

- 驗證當 `USER-A2` 已扣款成功、但 `USER-B2` 因帳戶凍結拒絕入帳時，SAGA 自動啟動補償退款。
- 驗證 `USER-A2` 原扣款金額 `2000` 被完整退回（餘額恢復 `10000`，且 H2 `account_transactions` 狀態為 `REFUNDED`）。
- 驗證 `event_logs` 依序記錄 **7 筆**事件，且異常與補償鏈路（第 4、5、6 筆）`priority` 自動提升為 **`9`**。

---

## 步驟 1：建立轉出帳戶（`USER-A2`）與轉入帳戶（`USER-B2`）

### 1-1. 建立 `USER-A2`
- **Endpoint**：`POST /api/accounts`
- **Request Data**：
  ```json
  {
    "customerId": "USER-A2",
    "ownerName": "Alice-Comp",
    "initialBalance": 10000
  }
  ```
- **預期 Response**（HTTP `201 Created`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-A2",
    "ownerName": "Alice-Comp",
    "balance": 10000,
    "status": "ACTIVE",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

### 1-2. 建立 `USER-B2`
- **Endpoint**：`POST /api/accounts`
- **Request Data**：
  ```json
  {
    "customerId": "USER-B2",
    "ownerName": "Bob-Frozen",
    "initialBalance": 1000
  }
  ```
- **預期 Response**（HTTP `201 Created`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-B2",
    "ownerName": "Bob-Frozen",
    "balance": 1000,
    "status": "ACTIVE",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

---

## 步驟 2：凍結轉入帳戶（`USER-B2`）

- **Endpoint**：`POST /api/accounts/customer/USER-B2/freeze`
- **Request Data**：無 Body
- **預期 Response**（HTTP `200 OK`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-B2",
    "ownerName": "Bob-Frozen",
    "balance": 1000,
    "status": "FROZEN",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

---

## 步驟 3：發起轉帳（觸發扣款 → 入帳失敗 → 高優先級補償退款）

- **Endpoint**：`POST /api/transfers`
- **Request Data**：
  ```json
  {
    "fromCustomerId": "USER-A2",
    "toCustomerId": "USER-B2",
    "amount": 2000
  }
  ```
- **預期同步 Response**（HTTP `201 Created`；記下 `transferId` 與 `sagaId`）：
  ```json
  {
    "transferId": "<transferId>",
    "sagaId": "<sagaId>",
    "fromCustomerId": "USER-A2",
    "toCustomerId": "USER-B2",
    "amount": 2000,
    "status": "PENDING",
    "debitTransactionId": null,
    "creditTransactionId": null,
    "failureReason": null,
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

---

## 步驟 4：驗證轉帳最終狀態（補償收尾後為 `FAILED`）

- **Endpoint**：`GET /api/transfers/{transferId}`
- **預期 Response**（HTTP `200 OK`）：
  ```json
  {
    "transferId": "<transferId>",
    "sagaId": "<sagaId>",
    "fromCustomerId": "USER-A2",
    "toCustomerId": "USER-B2",
    "amount": 2000,
    "status": "FAILED",
    "debitTransactionId": "<UUID-debit-tx>",
    "creditTransactionId": null,
    "failureReason": "Target account is frozen or inactive: USER-B2 (status=FROZEN)",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

---

## 步驟 5：驗證雙方帳戶餘額（`USER-A2` 已全額退回）

### 5-1. 查詢轉出帳戶 `USER-A2`
- **Endpoint**：`GET /api/accounts/customer/USER-A2`
- **預期 Response**（HTTP `200 OK`，餘額由扣款後的 `8000` 自動退回 **`10000`**）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-A2",
    "ownerName": "Alice-Comp",
    "balance": 10000,
    "status": "ACTIVE",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

### 5-2. 查詢轉入帳戶 `USER-B2`
- **Endpoint**：`GET /api/accounts/customer/USER-B2`
- **預期 Response**（HTTP `200 OK`，維持 `1000` 且 `status = FROZEN`）：
  ```json
  {
    "accountId": "<UUID>",
    "customerId": "USER-B2",
    "ownerName": "Bob-Frozen",
    "balance": 1000,
    "status": "FROZEN",
    "createdAt": "...",
    "updatedAt": "..."
  }
  ```

---

## 步驟 6：驗證 `event_logs` 補償時間軸與高優先級 `9`

- **Endpoint**：`GET /api/event-logs/correlation/{sagaId}`
- **預期 Response**（HTTP `200 OK`，依 `sequenceNo` 遞增共 **7 筆**，優先級依序為 **`4, 4, 4, 9, 9, 9, 4`**）：
  ```json
  [
    {
      "sequenceNo": 10,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<transferId>",
      "eventName": "TransferRequestedEvent",
      "destination": "/exchanges/transfer.topic/transfer.requested",
      "priority": 4,
      "payload": "{...\"fromCustomerId\":\"USER-A2\",\"toCustomerId\":\"USER-B2\",\"amount\":2000...}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 11,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<USER-A2 accountId>",
      "eventName": "AccountDebitedEvent",
      "destination": "/exchanges/account.topic/account.debited",
      "priority": 4,
      "payload": "{...\"customerId\":\"USER-A2\",\"amount\":2000,\"remainingBalance\":8000...}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 12,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<transferId>",
      "eventName": "TransferDebitedEvent",
      "destination": "/exchanges/transfer.topic/transfer.debited",
      "priority": 4,
      "payload": "{...\"toCustomerId\":\"USER-B2\",\"amount\":2000...}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 13,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<USER-B2 accountId>",
      "eventName": "AccountCreditFailedEvent",
      "destination": "/exchanges/account.topic/account.credit.failed",
      "priority": 9,
      "payload": "{...\"customerId\":\"USER-B2\",\"reason\":\"Target account is frozen or inactive: USER-B2 (status=FROZEN)\"...}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 14,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<transferId>",
      "eventName": "TransferCompensationStartedEvent",
      "destination": "/exchanges/transfer.topic/transfer.compensation.started",
      "priority": 9,
      "payload": "{...\"fromCustomerId\":\"USER-A2\",\"debitTransactionId\":\"<UUID-debit-tx>\",\"amount\":2000...}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 15,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<USER-A2 accountId>",
      "eventName": "AccountRefundedEvent",
      "destination": "/exchanges/account.topic/account.refunded",
      "priority": 9,
      "payload": "{...\"customerId\":\"USER-A2\",\"amount\":2000,\"restoredBalance\":10000...}",
      "occurredAt": "...",
      "recordedAt": "..."
    },
    {
      "sequenceNo": 16,
      "eventId": "<UUID>",
      "correlationId": "<sagaId>",
      "aggregateId": "<transferId>",
      "eventName": "TransferFailedEvent",
      "destination": "/exchanges/transfer.topic/transfer.failed",
      "priority": 4,
      "payload": "{...\"transferId\":\"<transferId>\",\"reason\":\"Target account is frozen or inactive: USER-B2 (status=FROZEN)\"...}",
      "occurredAt": "...",
      "recordedAt": "..."
    }
  ]
  ```

### 事件時間軸說明

| 順序 (`seq`) | 事件名稱 (`eventName`) | 發出方 (Aggregate) | 優先級 | 發送路由 (`destination`) | 消費佇列 / 接手動作 | 業務意義與狀態變化 |
| :---: | :--- | :--- | :---: | :--- | :--- | :--- |
| **1 (`#10`)** | **`TransferRequestedEvent`** | `Transfer` | `4` | `/exchanges/transfer.topic/transfer.requested` | `account.saga.queue` (`AccountSagaAmqpListener`) | **發起轉帳請求**：呼叫 `POST /api/transfers` 建立狀態為 `PENDING` 的轉帳單，通知帳戶端對 `USER-A2` 扣款 `2000`。 |
| **2 (`#11`)** | **`AccountDebitedEvent`** | `Account` (`USER-A2`) | `4` | `/exchanges/account.topic/account.debited` | `transfer.saga.reply.queue` (`TransferSagaReplyAmqpListener`) | **轉出帳戶扣款成功**：`USER-A2` 扣款 `2000`（餘額 `10000 → 8000`）並寫入扣款明細（`debitTransactionId`），回報給轉帳編排端。 |
| **3 (`#12`)** | **`TransferDebitedEvent`** | `Transfer` | `4` | `/exchanges/transfer.topic/transfer.debited` | `account.saga.queue` (`AccountSagaAmqpListener`) | **進入已扣款階段**：轉帳單狀態推進為 `DEBITED`，接著通知帳戶端對 `USER-B2` 入帳 `2000`。 |
| **4 (`#13`)** | **`AccountCreditFailedEvent`** | `Account` (`USER-B2`) | **`9`** | `/exchanges/account.topic/account.credit.failed` | `transfer.saga.reply.queue` (`TransferSagaReplyAmqpListener`) | **轉入帳戶入帳失敗（高優先級）**：因 `USER-B2` 處於 `FROZEN` 狀態拒絕入帳，以 Priority `9` 緊急回報失敗原因。 |
| **5 (`#14`)** | **`TransferCompensationStartedEvent`** | `Transfer` | **`9`** | `/exchanges/transfer.topic/transfer.compensation.started` | `account.saga.queue` (`AccountSagaAmqpListener`) | **啟動退款補償（高優先級）**：轉帳單狀態轉為 `COMPENSATING`，以 Priority `9` 指示帳戶端依 `debitTransactionId` 將 `2000` 退還 `USER-A2`。 |
| **6 (`#15`)** | **`AccountRefundedEvent`** | `Account` (`USER-A2`) | **`9`** | `/exchanges/account.topic/account.refunded` | `transfer.saga.reply.queue` (`TransferSagaReplyAmqpListener`) | **原帳戶退款完成（高優先級）**：`USER-A2` 餘額恢復（`8000 → 10000`）且原扣款明細更新為 `REFUNDED`，以 Priority `9` 回報補償成功。 |
| **7 (`#16`)** | **`TransferFailedEvent`** | `Transfer` | `4` | `/exchanges/transfer.topic/transfer.failed` | 無固定訂閱者（終態廣播事件） | **轉帳最終失敗**：轉帳單狀態收斂為最終態 `FAILED`（保留失敗原因），對外廣播供通知／稽核等下游服務訂閱。 |

> **補充**：若緊接在案例 01 之後連續執行，步驟 1 建立 `USER-A2`、`USER-B2` 會寫入 `#8`、`#9` 兩筆 `AccountCreatedEvent`，因此本筆轉帳的 `sequenceNo` 會從 `#10` 開始。

---

## 通過準則檢核表

- [ ] `GET /api/transfers/{transferId}`：`status == "FAILED"`、`debitTransactionId` 有值（代表曾扣款）、`creditTransactionId == null`。
- [ ] `USER-A2` 餘額完整退回 `10000`，`USER-B2` 餘額維持 `1000`。
- [ ] `GET /api/event-logs/correlation/{sagaId}` 精準回傳 7 筆事件，且第 4、5、6 筆（`AccountCreditFailedEvent`、`TransferCompensationStartedEvent`、`AccountRefundedEvent`）`priority` 皆為 `9`。
- [ ] （選配 H2 Console 檢核）`SELECT * FROM ACCOUNT_TRANSACTIONS;` 中 `USER-A2` 對應紀錄 `STATUS = 'REFUNDED'`。
