# 流程 02：轉入帳戶凍結 → 高優先級補償退款流程（Compensation Path）

> **所屬總覽**：[轉帳 SAGA 流程與拓撲對應總覽](./README.md)  
> **觸發條件**：轉出帳戶（`USER-A`）扣款成功後，轉入帳戶（`USER-B`）處於 `FROZEN` 狀態導致入帳失敗  
> **狀態演進**：`PENDING` → `DEBITED` → `COMPENSATING` → `FAILED`（原扣款已全額退回 `USER-A`）

---

## 1. 本流程使用的拓撲與 Bindings（共 6 條：前 3 條正向 + 後 3 條高優先級補償）

| 順序 | 階段 | Source Exchange | Routing Key | Destination Queue | 對應事件 | 優先級 |
| :-: | :--- | :--- | :--- | :--- | :--- | :-: |
| 1 | 正向 | `transfer.topic` | `transfer.requested` | `account.saga.queue` | `TransferRequestedEvent` | 4 |
| 2 | 正向 | `account.topic` | `account.debited` | `transfer.saga.reply.queue` | `AccountDebitedEvent` | 4 |
| 3 | 正向 | `transfer.topic` | `transfer.debited` | `account.saga.queue` | `TransferDebitedEvent` | 4 |
| 4 | **異常** | `account.topic` | `account.credit.failed` | `transfer.saga.reply.queue` | `AccountCreditFailedEvent` | **9** |
| 5 | **補償** | `transfer.topic` | `transfer.compensation.started` | `account.saga.queue` | `TransferCompensationStartedEvent` | **9** |
| 6 | **補償** | `account.topic` | `account.refunded` | `transfer.saga.reply.queue` | `AccountRefundedEvent` | **9** |
| 終態 | 收尾 | `transfer.topic` | `transfer.failed` | *(廣播終態，無 SAGA 消費者)* | `TransferFailedEvent` | 4 |

> [!TIP]
> **為何異常與補償事件自動設為 Priority `9`？**  
> 當系統高併發湧入大量常規轉帳（Priority `4`）時，將 `AccountCreditFailedEvent`、`TransferCompensationStartedEvent` 與 `AccountRefundedEvent` 透過 `application.yml`（`app.amqp.domain-events.priorities`）提升為最高優先級 `9`，可加速完成資金退還、縮短使用者資金被鎖定的時間窗口（詳見 [amqp-priority.md](../../knowledge/amqp-priority.md)）。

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

    User->>TC: POST /api/transfers (USER-A -> USER-B[FROZEN], 2000)
    TC->>DB: Transfer(PENDING) + event_logs(TransferRequestedEvent)
    TC->>MQ: transfer.requested (Priority 4)

    MQ->>AL: account.saga.queue (TransferRequestedEvent)
    AL->>DB: USER-A 扣款 2000 (DEBITED) + event_logs(AccountDebitedEvent)
    AL->>MQ: account.debited (Priority 4)

    MQ->>TL: transfer.saga.reply.queue (AccountDebitedEvent)
    TL->>DB: Transfer -> DEBITED + event_logs(TransferDebitedEvent)
    TL->>MQ: transfer.debited (Priority 4)

    MQ->>AL: account.saga.queue (TransferDebitedEvent)
    AL->>DB: 檢查 USER-B 為 FROZEN（拒絕入帳）+ event_logs(AccountCreditFailedEvent)
    AL->>MQ: account.credit.failed (Priority 9)

    MQ->>TL: transfer.saga.reply.queue (AccountCreditFailedEvent)
    TL->>DB: Transfer -> COMPENSATING + event_logs(TransferCompensationStartedEvent)
    TL->>MQ: transfer.compensation.started (Priority 9)

    MQ->>AL: account.saga.queue (TransferCompensationStartedEvent)
    AL->>DB: USER-A 退還 2000 (明細 DEBITED -> REFUNDED) + event_logs(AccountRefundedEvent)
    AL->>MQ: account.refunded (Priority 9)

    MQ->>TL: transfer.saga.reply.queue (AccountRefundedEvent)
    TL->>DB: Transfer -> FAILED + event_logs(TransferFailedEvent)
    TL->>MQ: transfer.failed (Priority 4)
```

---

## 3. 關鍵防呆與冪等設計

1. **為何必須補償？**：步驟 2 已將 `USER-A` 的 2,000 元扣款並提交至資料庫，當步驟 4 `USER-B` 入帳失敗時，無法回滾先前已 Commit 的本地交易，必須透過**語意補償動作**（`Account.refund`）將金額退回。
2. **補償退款冪等保護**：`Account.refund(transferId, sagaId)` 會檢查該筆 `transferId` 的明細狀態是否為 `DEBITED`；若同一筆 `TransferCompensationStartedEvent` 因網路抖動重複投遞，第二次發現狀態已是 `REFUNDED` 即冪等忽略，絕不重複入帳。

---

## 4. Swagger UI 實測與驗證結果

1. 凍結轉入帳戶：`POST /api/accounts/customer/USER-B/freeze`（確認回應 `status = FROZEN`）。
2. 發起轉帳：`POST /api/transfers`：`{ "fromCustomerId": "USER-A", "toCustomerId": "USER-B", "amount": 2000 }`。
3. 預期檢核：
   - `GET /api/transfers/{transferId}`：`status = FAILED`，`failureReason` 包含 `Target account is frozen or inactive`。
   - `GET /api/accounts/customer/USER-A`：餘額完整退回轉帳前金額（H2 `account_transactions` 狀態為 `REFUNDED`）。
   - `GET /api/accounts/customer/USER-B`：餘額完全不變，且無新增轉帳明細。
   - `GET /api/event-logs/correlation/{sagaId}`：依序回傳 **7 筆**事件，其 `priority` 序列精準為 **`[4, 4, 4, 9, 9, 9, 4]`**。
