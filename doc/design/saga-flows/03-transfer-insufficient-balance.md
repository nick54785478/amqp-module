# 流程 03：轉出帳戶餘額不足 → 快速失敗流程（Fast-Fail Path）

> **所屬總覽**：[轉帳 SAGA 流程與拓撲對應總覽](./README.md)  
> **觸發條件**：轉出帳戶（`USER-A`）餘額小於轉帳金額，或轉出帳戶本身為 `FROZEN`  
> **狀態演進**：`PENDING` → `FAILED`（未扣款，無須進入 `COMPENSATING`）

---

## 1. 本流程使用的拓撲與 Bindings（共 2 條）

| 順序 | Source Exchange | Routing Key | Destination Queue | 對應事件 | 優先級 |
| :-: | :--- | :--- | :--- | :--- | :-: |
| 1 | `transfer.topic` | `transfer.requested` | `account.saga.queue` | `TransferRequestedEvent` | 4 |
| 2 | `account.topic` | `account.debit.failed` | `transfer.saga.reply.queue` | `AccountDebitFailedEvent` | **9** |
| 終態 | `transfer.topic` | `transfer.failed` | *(廣播終態，無 SAGA 消費者)* | `TransferFailedEvent` | 4 |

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

    User->>TC: POST /api/transfers (USER-A -> USER-B, 99999)
    TC->>DB: Transfer(PENDING) + event_logs(TransferRequestedEvent)
    TC->>MQ: transfer.requested (Priority 4)

    MQ->>AL: account.saga.queue (TransferRequestedEvent)
    AL->>DB: 檢核 USER-A 餘額不足（不扣款、不建明細）+ event_logs(AccountDebitFailedEvent)
    AL->>MQ: account.debit.failed (Priority 9)

    MQ->>TL: transfer.saga.reply.queue (AccountDebitFailedEvent)
    TL->>DB: Transfer(PENDING -> FAILED) + event_logs(TransferFailedEvent)
    TL->>MQ: transfer.failed (Priority 4)
```

---

## 3. 設計重點：為何不走補償流程？

- 在第一步轉出帳戶扣款即被領域規則攔截（`Account.debit` 驗證 `balance < amount`），此時系統內**沒有任何已扣款或已鎖定的外部資源**。
- `TransferSagaReplyAmqpListener` 收到 `AccountDebitFailedEvent` 後，直接呼叫 `AdvanceTransferSagaUseCase.failBeforeDebit(...)` 將狀態從 `PENDING` 直接轉入終態 `FAILED`，避免發送無意義的補償事件並節省 AMQP 網路往返。

---

## 4. Swagger UI 實測與驗證結果

1. 發起超額轉帳：`POST /api/transfers`：`{ "fromCustomerId": "USER-A", "toCustomerId": "USER-B", "amount": 99999 }`。
2. 預期檢核：
   - `GET /api/transfers/{transferId}`：`status = FAILED`，`debitTransactionId = null`，`failureReason` 包含 `Insufficient balance`。
   - `GET /api/accounts/customer/USER-A` 與 `USER-B`：雙方餘額完全不受影響。
   - `GET /api/event-logs/correlation/{sagaId}`：依序回傳 **3 筆**事件（`TransferRequestedEvent` → `AccountDebitFailedEvent` → `TransferFailedEvent`），優先級序列為 **`[4, 9, 4]`**。
