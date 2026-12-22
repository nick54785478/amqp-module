# 精簡 AMQP 1.0 SAGA 示範設計文件（Transfer + Account）

> **定位**：專為 `amqp-module`（Spring Boot 4.2.0 通用 AMQP 1.0 + H2 + Swagger UI）打造的**最小可行 SAGA 範例**——僅用 **2 個聚合根、2 個 Topic Exchange、2 個 SAGA Queue**，即完整涵蓋 `DomainEvent`、`AFTER_COMMIT`、外部化組態路由、高優先級（`9`）補償插隊與冪等保護。  
> **搭配閱讀**：[event-architecture-design.md](./event-architecture-design.md)｜[各 SAGA 流程獨立拆解（01～03）](./saga-flows/README.md)｜[rabbitmq-saga-topology-setup.md](../testing/rabbitmq-saga-topology-setup.md)

---

## 1. 兩個 Aggregate 職責與邊界

| Aggregate | 領域邊界與核心不變量 | H2 資料表 | 發布之 Domain Event（配置於 `application.yml`） |
| :--- | :--- | :--- | :--- |
| **Account** | 使用者帳戶餘額、啟用／凍結狀態（`ACTIVE`/`FROZEN`）與逐筆轉帳明細 `AccountTransaction`（冪等扣款、入帳與補償退款） | `accounts`、`account_transactions` | • `AccountCreatedEvent` → `/exchanges/account.topic/account.created`<br>• `AccountDebitedEvent` → `/exchanges/account.topic/account.debited`<br>• `AccountDebitFailedEvent`（Priority 9）→ `/exchanges/account.topic/account.debit.failed`<br>• `AccountCreditedEvent` → `/exchanges/account.topic/account.credited`<br>• `AccountCreditFailedEvent`（Priority 9）→ `/exchanges/account.topic/account.credit.failed`<br>• `AccountRefundedEvent`（Priority 9）→ `/exchanges/account.topic/account.refunded` |
| **Transfer** | 兩步轉帳 SAGA 狀態機（`PENDING` → `DEBITED` → `COMPLETED` / `COMPENSATING` → `FAILED`） | `transfers` | • `TransferRequestedEvent` → `/exchanges/transfer.topic/transfer.requested`<br>• `TransferDebitedEvent` → `/exchanges/transfer.topic/transfer.debited`<br>• `TransferCompensationStartedEvent`（Priority 9）→ `/exchanges/transfer.topic/transfer.compensation.started`<br>• `TransferCompletedEvent` → `/exchanges/transfer.topic/transfer.completed`<br>• `TransferFailedEvent` → `/exchanges/transfer.topic/transfer.failed` |

---

## 2. AMQP 1.0 精簡拓撲（2 Exchanges / 2 SAGA Queues）

```mermaid
flowchart LR
    TransferRepo["TransferRepositoryAdapter (AFTER_COMMIT)"] -->|transfer.*| TransferEx["transfer.topic (Topic Exchange)"]
    AccountRepo["AccountRepositoryAdapter (AFTER_COMMIT)"] -->|account.*| AccountEx["account.topic (Topic Exchange)"]

    TransferEx -->|"transfer.requested / transfer.debited / transfer.compensation.started"| AccQ["/queues/account.saga.queue"]
    AccountEx -->|"account.debited / debit.failed / credited / credit.failed / refunded"| ReplyQ["/queues/transfer.saga.reply.queue"]

    AccQ --> AccListener["AccountSagaAmqpListener"]
    ReplyQ --> ReplyListener["TransferSagaReplyAmqpListener"]

    AccListener --> AccUC["ManageAccountUseCase"]
    ReplyListener --> TransferUC["AdvanceTransferSagaUseCase"]
```

---

## 3. Transfer Aggregate SAGA 狀態機

```mermaid
stateDiagram-v2
    [*] --> PENDING: request() / TransferRequestedEvent
    PENDING --> DEBITED: markSourceDebited() / TransferDebitedEvent
    PENDING --> FAILED: failBeforeDebit() / TransferFailedEvent
    DEBITED --> COMPLETED: complete() / TransferCompletedEvent
    DEBITED --> COMPENSATING: startCompensation() / TransferCompensationStartedEvent (Priority 9)
    COMPENSATING --> FAILED: completeCompensation() / TransferFailedEvent
    COMPLETED --> [*]
    FAILED --> [*]
```

---

## 4. 三條 SAGA 端到端實測情境（Swagger UI + H2 + RabbitMQ）

前置準備請參考 [rabbitmq-saga-topology-setup.md](../testing/rabbitmq-saga-topology-setup.md)，啟動應用後開啟 **Swagger UI**（`http://localhost:8080/swagger-ui.html`）與 **H2 Console**（`http://localhost:8080/h2-console`，JDBC URL：`jdbc:h2:mem:amqp_db`，User：`sa`，密碼留空）：

### 前置：建立兩個使用者帳戶
1. `POST /api/accounts`：`{ "customerId": "USER-A", "ownerName": "Alice", "initialBalance": 10000 }`
2. `POST /api/accounts`：`{ "customerId": "USER-B", "ownerName": "Bob", "initialBalance": 1000 }`

### 情境 A：正向轉帳成功
1. `POST /api/transfers`：`{ "fromCustomerId": "USER-A", "toCustomerId": "USER-B", "amount": 3000 }`
2. AMQP 1.0 自動驅動：`TransferRequestedEvent` → `AccountDebitedEvent` → `TransferDebitedEvent` → `AccountCreditedEvent` → `TransferCompletedEvent`。
3. 驗證結果：
   - `GET /api/transfers/{transferId}`：`status = COMPLETED`、`debitTransactionId` 與 `creditTransactionId` 皆已填滿。
   - `GET /api/accounts/customer/USER-A`：`balance = 7000`；`GET /api/accounts/customer/USER-B`：`balance = 4000`。

### 情境 B：轉入帳戶已凍結 → 自動高優先級補償退款（核心 SAGA 補償展示）
1. 先凍結轉入帳戶：`POST /api/accounts/customer/USER-B/freeze`（狀態轉為 `FROZEN`）。
2. 發起轉帳：`POST /api/transfers`：`{ "fromCustomerId": "USER-A", "toCustomerId": "USER-B", "amount": 2000 }`。
3. AMQP 1.0 自動驅動：`USER-A` 先扣款 `2000`（暫降為 `5000`）→ `USER-B` 入帳失敗發 `AccountCreditFailedEvent`（Priority 9）→ `TransferCompensationStartedEvent`（Priority 9）→ `USER-A` 自動退款回 **`7000`**（`AccountRefundedEvent`，Priority 9）→ `TransferFailedEvent`。
4. 驗證結果：
   - `GET /api/transfers/{transferId}`：`status = FAILED`（`failureReason` 顯示 `Target account is frozen`）。
   - `GET /api/accounts/customer/USER-A`：`balance` 完整退回 **`7000`**；`USER-B` 維持 **`4000`**。

### 情境 C：轉出帳戶餘額不足 → 快速失敗（無須補償）
1. `POST /api/transfers`：`{ "fromCustomerId": "USER-A", "toCustomerId": "USER-B", "amount": 99999 }`。
2. AMQP 1.0 自動驅動：`TransferRequestedEvent` → `AccountDebitFailedEvent`（Priority 9）→ `TransferFailedEvent`，`Transfer` 直接轉為 `FAILED`，雙方餘額完全不變。

---

## 5. 本範例驗證到的 `amqp-module` 核心特性

- **純淨核心模組隔離**：`DomainEvent`（`domain/shared/event/`）零框架、零 Lombok，不依賴 `BaseEvent`；新增任何事件僅需在 `application.yml` 補一行路由，不需修改 `DomainEventAssembler`。
- **完整領域事件歷程表（`event_logs`）**：`DomainEventAmqpPublisher` 於同一個資料庫交易內透過 `EventLogRecorder` 自動將所有領域事件寫入 H2 `event_logs` 資料表（記錄序號、`correlation_id`、`aggregate_id`、`event_name`、`destination`、`priority`、JSON `payload` 與時間戳）；除了可於 H2 Console 查詢外，亦可直接透過 Swagger UI 呼叫 `GET /api/event-logs` 或 `GET /api/event-logs/correlation/{correlationId}` 檢視完整時間軸。
- **交易一致性（`AFTER_COMMIT`）**：`AccountRepositoryAdapter` 與 `TransferRepositoryAdapter` 皆於資料庫 Commit 後才透過 `DomainEventAmqpPublisher` 送出 AMQP 1.0 訊息；若交易 Rollback，連同 `event_logs` 歷程亦同步回滾，防止任何幽靈紀錄與幽靈事件。
- **AMQP 1.0 優先級插隊**：失敗與補償事件皆設為 Priority `9`，優先於一般常規流量（Priority `4`）處理。
- **冪等與樂觀鎖**：`Account` 以 `transferId` 防止重複扣款／入帳／退款，`AccountEntity` 與 `TransferEntity` 皆配置 JPA `@Version`。
