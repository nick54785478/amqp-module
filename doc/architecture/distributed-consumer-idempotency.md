# AMQP 1.0 分散式消費端冪等性與分散式鎖架構決策指南

> **適用對象**：基於 `amqp-module` 開發多實例（多 Pod）微服務之架構師與後端開發者  
> **關聯文件**：[amqp-retry-dlq-reconnect-design.md](../design/amqp-retry-dlq-reconnect-design.md)、[inbound-event-dispatching-architecture.md](./inbound-event-dispatching-architecture.md)、[saga-domain-event-example.md](../design/saga-domain-event-example.md)

---

## 1. 背景：為什麼 AMQP 1.0 消費端必須具備分散式冪等？

AMQP 1.0 協議與主流 Broker（RabbitMQ 4.x、ActiveMQ Artemis、Azure Service Bus）在生產環境提供的是 **At-Least-Once（至少一次）** 投遞保證，而非跨系統 Exactly-Once。下列情境皆可能導致同一筆事件被重複投遞：

1. **消費完成但回傳 `ACCEPTED` 前斷線**：Pod A 已提交資料庫交易，但在送出 AMQP 1.0 Settlement 前網路中斷或 Pod 重啟，Broker 隨即將該訊息重投給 Pod B。
2. **發送端重試重複發布**：發送端在 `send-timeout` 逾時後觸發 Producer Retry，實際上首次訊息已進入 Broker，導致佇列出現兩筆相同業務語意事件。
3. **人工重放（DLQ Replay）**：維運人員自死信佇列重放訊息時，部分子步驟可能早已成功。

> **關鍵前提**：單機記憶體去重（`ConcurrentHashMap` / 本機 Caffeine Cache）在多 Pod 分散式環境**完全無效**（Pod A 的快取無法攔截 Pod B 收到的重複訊息），分散式冪等必須建立在**共享儲存的原子約束**之上。

---

## 2. 本專案現有分散式冪等機制剖析

在 `amqp-module` 現有實作中，即使部署多台 Pod 同時消費 `/queues/account.saga.queue` 與 `/queues/transfer.saga.reply.queue`，仍透過 **「DB `@Version` 樂觀鎖 + 領域冪等檢查 + 方案 A 自動重試」** 達成強一致的分散式冪等：

```mermaid
sequenceDiagram
    participant Broker as RabbitMQ 4.x (Quorum Queue)
    participant PodA as Pod A (@AmqpListener)
    participant PodB as Pod B (@AmqpListener)
    participant DB as Shared Database (accounts / transfers)

    Note over Broker,PodB: 同一筆 TransferRequestedEvent (transferId=T1) 同時送達兩台 Pod
    Broker->>PodA: Delivery #1 (T1)
    Broker->>PodB: Delivery #2 (T1, Duplicate)

    PodA->>DB: SELECT account WHERE customer_id='USER-A' (version=0)
    PodB->>DB: SELECT account WHERE customer_id='USER-A' (version=0)

    PodA->>DB: UPDATE accounts SET balance=7000, version=1 WHERE version=0<br/>+ INSERT account_transactions(transfer_id=T1)
    DB-->>PodA: COMMIT OK (1 row updated)
    PodA->>Broker: Settlement: ACCEPTED

    PodB->>DB: UPDATE accounts SET balance=7000, version=1 WHERE version=0
    DB-->>PodB: 0 rows updated -> OptimisticLockingFailureException (ROLLBACK)

    Note over PodB: 方案 A RetryTemplate 未排除樂觀鎖例外 -> 退避重試
    PodB->>DB: Retry #1: SELECT account (version=1, 已含 T1 明細)
    Note over PodB: Account.findTransactionByTransferId(T1) 命中 -> 冪等略過（不扣款、不發事件）
    PodB->>Broker: Settlement: ACCEPTED
```

### 本專案已就位的防線 vs. 進階補強點

| 層級 | 對應程式碼 | 目前狀態 | 說明 |
| :--- | :--- | :---: | :--- |
| **領域冪等檢查** | [Account.java](../../src/main/java/com/example/amqp/domain/account/aggregate/root/Account.java)（`findTransactionByTransferId`）<br>[Transfer.java](../../src/main/java/com/example/amqp/domain/transfer/aggregate/root/Transfer.java)（狀態機重複檢核） | **已落地** | 同一 `transferId` 重複扣款／入帳／退款或重複回覆皆安全略過 |
| **DB 樂觀鎖序列化** | [AccountEntity.java](../../src/main/java/com/example/amqp/infrastructure/persistence/account/entity/AccountEntity.java)（`@Version`）<br>[TransferEntity.java](../../src/main/java/com/example/amqp/infrastructure/persistence/transfer/entity/TransferEntity.java)（`@Version`） | **已落地** | 攔截同毫秒併發寫入同一聚合根，失敗方自動回滾 |
| **自動重試收斂** | [AmqpResilienceConfiguration.java](../../src/main/java/com/example/amqp/config/config/AmqpResilienceConfiguration.java) | **已落地** | `OptimisticLockingFailureException` 屬於暫時性錯誤，自動重試後命中領域冪等正常 `ACCEPT` |
| **DB 複合唯一索引** | `account_transactions`: `UNIQUE(account_id, transfer_id)` | **建議補強** | 作為資料庫硬約束，即使未來移除 `@Version` 或繞過聚合根亦絕不重複寫入 |
| **通用去重表（Inbox）** | `processed_messages`: `UNIQUE(listener_id, message_id)` | **按需補強** | 適用於缺乏天然業務唯一鍵或無狀態的消費端 |

---

## 3. 核心架構決策：需要用到分散式鎖（Redis Lock）嗎？

### 3.1 結論：80% 的場景「不需要」分散式鎖

在關聯式資料庫為主的微服務架構中，**優先使用資料庫自身的 ACID 與唯一約束，而非引入 Redis 分散式鎖**。

| 比較面向 | DB 原子約束（`UNIQUE` + `@Version` / `FOR UPDATE`） | 分散式鎖（Redis `SET NX EX` / Redisson） | MQ 分片序列化（Consistent Hash + Single Active Consumer） |
| :--- | :--- | :--- | :--- |
| **與業務資料原子性** | **原生同交易（ACID）**，絕不出現「業務成功但去重紀錄失敗」 | 跨儲存系統，無原子交易保證 | 消費端單執行緒順序處理，需仍搭配 DB 冪等防重投 |
| **能否單獨保證冪等** | **可以**（唯一約束／狀態永久留存） | **不行！**（鎖釋放後若數分鐘後重投，仍會重複執行） | **不行**（僅防併發，不防延遲重投） |
| **常見隱患** | 超高熱點同筆 Row 時樂觀鎖重試率上升 | **TTL 過期（GC STW / Watchdog 續期失敗）造成雙重進入**、Redis 主從切換丟鎖（缺 Fencing Token） | 需額外規劃多佇列拓撲與 Rebalance |
| **維運複雜度** | **最低**（零額外元件） | 高（須維運高可用 Redis 與鎖續期） | 中（須管理分區佇列） |

> **破除常見迷思：「加了分散式鎖 ≠ 冪等」**  
> 分散式鎖解決的是「**同一時間不要有兩台 Pod 同時執行（互斥 / Mutual Exclusion）**」，但鎖釋放後，只要 Broker 在 10 秒或 10 分鐘後重投同一筆訊息，若沒有持久化去重紀錄或業務狀態檢查，照樣會重複扣款！

### 3.2 什麼情境才「真的需要」分散式鎖或替代方案？

| 業務情境 | 為什麼 DB 樂觀鎖不夠？ | 建議架構解法 |
| :--- | :--- | :--- |
| **1. 消費端直接呼叫無冪等保護的外部 API**（如第三方金流、簡訊、舊系統 HTTP） | DB 樂觀鎖只能在 `COMMIT` 時回滾資料庫，**無法收回兩台 Pod 同時發出的外部 HTTP 請求** | 1. **首選**：將 `messageId` / `transferId` 傳給外部系統作為 **Idempotency-Key**。<br>2. **次選（外部不支援時）**：先於 DB 獨立交易 `INSERT` 一筆 `PROCESSING` 狀態列（靠 `UNIQUE` 搶佔執行權，或輔以 Redis 鎖），取得執行權的唯一 Pod 才發出外部請求，完成後更新為 `DONE`。 |
| **2. 極端熱點帳戶／秒殺庫存**（每秒數百筆併發打同一筆 Row） | `@Version` 樂觀鎖會導致大量併發重試與 DB CPU 浪費 | 1. **DB 層**：於 Repository 改採悲觀鎖 `SELECT ... FOR UPDATE`（`@Lock(LockModeType.PESSIMISTIC_WRITE)`）。<br>2. **MQ 層**：依 `customerId` 做分區路由 + RabbitMQ **Single Active Consumer**，將同一帳戶請求自然排隊序列化。 |

---

## 4. 通用去重表設計（Transactional Inbox Pattern，選配範本）

若未來引入的微服務中，某些 Listener **沒有天然業務唯一鍵**（例如通用通知、報表累加、無狀態事件處理），建議於資料庫建立通用的 `processed_messages` 表，與業務異動在**同一個 `@Transactional` 內**寫入：

```sql
CREATE TABLE processed_messages (
    listener_id  VARCHAR(128) NOT NULL,
    message_id   VARCHAR(64)  NOT NULL,
    processed_at TIMESTAMP    NOT NULL,
    PRIMARY KEY (listener_id, message_id)
);
```

### 執行流程
1. Listener 進入應用層 `@Transactional` 交易。
2. 先執行 `INSERT INTO processed_messages (listener_id, message_id, processed_at)`（或透過 `MessageDeduplicatorPort` 呼叫）。
3. **首次處理**：`INSERT` 成功 → 執行業務邏輯 → 連同 `processed_messages` 與業務資料**同交易 `COMMIT`** → 回覆 `ACCEPT`。
   - 若業務中途拋出暫時性異常 → 交易 `ROLLBACK` → `processed_messages` **同步回滾不殘留** → 方案 A `RetryTemplate` 重試時可順利重新執行！
4. **重複訊息（無論是同時併發或數小時後重投）**：觸發資料庫 `DataIntegrityViolationException`（主鍵衝突）→ 辨識為重複訊息 → 記錄 `WARN` 日誌並正常返回（回覆 `ACCEPT`，不進 Retry 也不進 DLQ）。

> **資料清理**：可搭配定期排程清除超過保留期（例如 7–30 天，遠大於訊息最大存活與重放窗口）的歷史 `processed_messages` 紀錄，避免資料表無限膨脹。

---

## 5. 實務決策優先序（Architecture Decision Hierarchy）

面對任何新的 AMQP 1.0 Listener，依以下順序選擇最簡潔可靠的防線：

1. **第一順位（首選）**：**領域狀態機 + DB 唯一約束（`UNIQUE` / `@Version`）**，與業務同交易提交（本專案 `Account`、`Transfer` 採此模式）。
2. **第二順位**：無天然業務鍵時，採用 **Transactional Inbox（`processed_messages` 主鍵去重表）** 與業務同交易寫入。
3. **第三順位（高熱點）**：DB 悲觀鎖（`FOR UPDATE`）或 MQ 依業務鍵分片 + Single Active Consumer。
4. **第四順位（外部副作用）**：優先向外部服務傳遞 **Idempotency-Key**；僅當外部服務完全不支援時，才搭配 DB `PROCESSING` 佔位狀態列或 Redis 分散式鎖。

### 六角形架構邊界守則（對齊 `AGENTS.md`）
- **`domain/`**：僅封裝純 Java 領域狀態機與業務冪等不變量（如 `Account.findTransactionByTransferId`），不引入任何鎖或資料庫註解。
- **`application/port/out/`**：若需通用去重抽象，可定義純介面 `MessageDeduplicatorPort`（不暴露 JPA / Redis 型別）。
- **`infrastructure/`**：實作 JPA `@Version`、`@UniqueConstraint`、`processed_messages` 或選配 Redis 適配器。
