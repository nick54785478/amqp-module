# 流程 01：正向轉帳成功流程（Happy Path）

> **所屬總覽**：[轉帳 SAGA 流程與拓撲對應總覽](./README.md)  
> **觸發條件**：轉出帳戶（`USER-A`）為 `ACTIVE` 且餘額充足；轉入帳戶（`USER-B`）為 `ACTIVE`  
> **狀態演進**：`PENDING` → `DEBITED` → `COMPLETED`

---

## 1. 本流程使用的拓撲與 Bindings（共 4 條）

| 順序 | Source Exchange | Routing Key | Destination Queue | 對應事件 | 優先級 |
| :-: | :--- | :--- | :--- | :--- | :-: |
| 1 | `transfer.topic` | `transfer.requested` | `account.saga.queue` | `TransferRequestedEvent` | 4 |
| 2 | `account.topic` | `account.debited` | `transfer.saga.reply.queue` | `AccountDebitedEvent` | 4 |
| 3 | `transfer.topic` | `transfer.debited` | `account.saga.queue` | `TransferDebitedEvent` | 4 |
| 4 | `account.topic` | `account.credited` | `transfer.saga.reply.queue` | `AccountCreditedEvent` | 4 |
| 終態 | `transfer.topic` | `transfer.completed` | *(廣播終態，無 SAGA 消費者)* | `TransferCompletedEvent` | 4 |

---

## 2. 端到端時序圖

```mermaid
sequenceDiagram
    autonumber
    actor User as Client / Swagger UI
    participant TC as TransferController & Service
    participant DB as H2 (transfers / accounts / event_logs)
    participant MQ as RabbitMQ 4.x (AMQP 1.0)
    participant AL as AccountSagaAmqpListener
    participant TL as TransferSagaReplyAmqpListener

    User->>TC: POST /api/transfers (USER-A -> USER-B, 3000)
    TC->>DB: 儲存 Transfer(PENDING) + 寫入 event_logs(TransferRequestedEvent)
    Note right of DB: DB Commit (AFTER_COMMIT)
    TC->>MQ: /exchanges/transfer.topic/transfer.requested

    MQ->>AL: account.saga.queue (TransferRequestedEvent)
    AL->>DB: USER-A 扣款 3000 + 寫入 DEBITED 明細 + event_logs(AccountDebitedEvent)
    AL->>MQ: /exchanges/account.topic/account.debited

    MQ->>TL: transfer.saga.reply.queue (AccountDebitedEvent)
    TL->>DB: Transfer -> DEBITED + event_logs(TransferDebitedEvent)
    TL->>MQ: /exchanges/transfer.topic/transfer.debited

    MQ->>AL: account.saga.queue (TransferDebitedEvent)
    AL->>DB: USER-B 入帳 3000 + 寫入 CREDITED 明細 + event_logs(AccountCreditedEvent)
    AL->>MQ: /exchanges/account.topic/account.credited

    MQ->>TL: transfer.saga.reply.queue (AccountCreditedEvent)
    TL->>DB: Transfer -> COMPLETED + event_logs(TransferCompletedEvent)
    TL->>MQ: /exchanges/transfer.topic/transfer.completed
```

---

## 3. 逐步驟程式碼與資料表變化

1. **發起轉帳**（`TransferController.request` → `TransferCommandService.request` → `Transfer.request`）：
   - `transfers` 新增一筆 `status = PENDING` 紀錄，產生唯一 `transferId` 與 `sagaId`。
   - 同交易寫入 `event_logs`（#1 `TransferRequestedEvent`），Commit 後送出至 `transfer.topic`。
2. **轉出帳戶扣款**（`AccountSagaAmqpListener` → `AccountCommandService.debit` → `Account.debit`）：
   - 依 `x-event-name = TransferRequestedEvent` 載入 `USER-A`，扣減餘額並新增 `AccountTransaction(status = DEBITED)`。
   - 同交易寫入 `event_logs`（#2 `AccountDebitedEvent`），Commit 後送出至 `account.topic`。
3. **轉帳推進至已扣款**（`TransferSagaReplyAmqpListener` → `TransferCommandService.markSourceDebited`）：
   - 紀錄 `debitTransactionId`，將 `Transfer` 狀態改為 `DEBITED`。
   - 同交易寫入 `event_logs`（#3 `TransferDebitedEvent`），Commit 後送出至 `transfer.topic`。
4. **轉入帳戶入帳**（`AccountSagaAmqpListener` → `AccountCommandService.credit` → `Account.credit`）：
   - 載入 `USER-B`，確認為 `ACTIVE` 後增加餘額並新增 `AccountTransaction(status = CREDITED)`。
   - 同交易寫入 `event_logs`（#4 `AccountCreditedEvent`），Commit 後送出至 `account.topic`。
5. **轉帳完成收尾**（`TransferSagaReplyAmqpListener` → `TransferCommandService.completeTransfer`）：
   - 紀錄 `creditTransactionId`，將 `Transfer` 狀態改為 `COMPLETED`。
   - 同交易寫入 `event_logs`（#5 `TransferCompletedEvent`），Commit 後廣播終態事件。

---

## 4. Swagger UI 實測與驗證結果

1. 建立帳戶：
   - `POST /api/accounts`：`{ "customerId": "USER-A", "ownerName": "Alice", "initialBalance": 10000 }`
   - `POST /api/accounts`：`{ "customerId": "USER-B", "ownerName": "Bob", "initialBalance": 1000 }`
2. 發起轉帳：
   - `POST /api/transfers`：`{ "fromCustomerId": "USER-A", "toCustomerId": "USER-B", "amount": 3000 }`
3. 預期檢核：
   - `GET /api/transfers/{transferId}`：`status = COMPLETED`，`debitTransactionId` 與 `creditTransactionId` 均非空。
   - `GET /api/accounts/customer/USER-A`：`balance = 7000`。
   - `GET /api/accounts/customer/USER-B`：`balance = 4000`。
   - `GET /api/event-logs/correlation/{sagaId}`：依序回傳 **5 筆**事件（`TransferRequestedEvent` → `AccountDebitedEvent` → `TransferDebitedEvent` → `AccountCreditedEvent` → `TransferCompletedEvent`），優先級皆為 `4`。
