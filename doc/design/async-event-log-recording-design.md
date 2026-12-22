# 領域事件歷程（`EventLog`）完整設計與非同步解耦架構文件

> **對應實作**：
> - 寫入端：[EventLogRecorder.java](../../src/main/java/com/example/amqp/infrastructure/messaging/recorder/EventLogRecorder.java)、[DomainEventAmqpPublisher.java](../../src/main/java/com/example/amqp/infrastructure/messaging/publisher/DomainEventAmqpPublisher.java)、[AmqpConfiguration.java](../../src/main/java/com/example/amqp/config/config/AmqpConfiguration.java)
> - 持久化：[EventLogEntity.java](../../src/main/java/com/example/amqp/infrastructure/persistence/eventlog/entity/EventLogEntity.java)、[EventLogJpaRepository.java](../../src/main/java/com/example/amqp/infrastructure/persistence/eventlog/repository/EventLogJpaRepository.java)
> - 查詢端：[EventLogController.java](../../src/main/java/com/example/amqp/presentation/controller/EventLogController.java)、[EventLogQueryService.java](../../src/main/java/com/example/amqp/application/service/EventLogQueryService.java)、[EventLogRepositoryAdapter.java](../../src/main/java/com/example/amqp/infrastructure/adapter/EventLogRepositoryAdapter.java)
>
> **關聯文件**：[event-architecture-design.md](./event-architecture-design.md)、[saga-domain-event-example.md](./saga-domain-event-example.md)  
> **實作狀態**：讀寫兩端均已完整落地，並通過全數 27 個離線測試

---

## 1. 模組定位與通用化設計原則

`EventLog` 是本 AMQP 1.0 基底模組內建的**通用領域事件稽核與時間軸追蹤機制**，核心設計原則如下：

1. **刻意去 SAGA 化（Generic Naming）**：
   - 不以 `SagaEvent` 命名，統一命名為 `EventLog` / `event_logs` 並以 `correlationId` 作為跨聚合關聯鍵。
   - 在轉帳 SAGA 中 `correlationId` 對應 `sagaId`；在非 SAGA 場景（如 `AccountCreatedEvent`）則預設為 `eventId`，使任意業務模組都能無縫複用同一張歷程表。
2. **基礎設施自動化攔截，領域層零感知**：
   - 任何聚合根只要發出實作 `DomainEvent` 的事件，皆自動經由 `DomainEventAmqpPublisher` 觸發記錄；`domain/` 與 `application/` 寫入業務無須撰寫任何「記日誌」程式碼。
3. **讀寫分離（CQRS）與非同步解耦**：
   - **寫入端**：不與主業務共用執行緒與交易，採「`AFTER_COMMIT` + 單執行緒 FIFO 執行緒池 + Spring `@Async` AOP」背景寫入。
   - **查詢端**：遵循 `AGENTS.md` 六角形分層，透過 `ListEventLogsUseCase` → `EventLogQueryService` → `EventLogRepositoryPort` 提供唯讀查詢投影。

---

## 2. 讀寫分離六角形架構全貌

```mermaid
flowchart LR
    subgraph WritePath["寫入路徑（非同步解耦、零侵入業務）"]
        RepoAdap["*RepositoryAdapter\n(Account / Transfer)"]
        Pub["DomainEventAmqpPublisher\n(AFTER_COMMIT)"]
        Rec["EventLogRecorder\n(@Async + REQUIRES_NEW)"]
        Pool["eventLogTaskExecutor\n(單執行緒 FIFO: event-log-1)"]
    end

    subgraph Persistence["Infrastructure Persistence"]
        Entity["EventLogEntity\n(Rich Model: record() / toView())"]
        JpaRepo["EventLogJpaRepository"]
        DB[("H2 / RDB\nevent_logs")]
    end

    subgraph ReadPath["查詢路徑（CQRS 唯讀投影）"]
        Ctrl["EventLogController\n(/api/event-logs)"]
        ResAsm["EventLogResourceAssembler"]
        UC["ListEventLogsUseCase\n(EventLogQueryService)"]
        Port["EventLogRepositoryPort"]
        ReadAdap["EventLogRepositoryAdapter"]
    end

    RepoAdap --> Pub
    Pub -->|afterCommit| Rec
    Rec -.->|Spring AOP Proxy| Pool
    Pool --> Entity --> JpaRepo --> DB

    Ctrl --> ResAsm --> UC --> Port --> ReadAdap --> JpaRepo
    Entity -->|toView| ReadAdap
```

---

## 3. 資料模型、`event_logs` Schema 與充血 Entity 設計

### 3.1 `event_logs` 資料表欄位定義

| 欄位名（DB） | Java 欄位 | 型別 / 長度 | 約束 / 索引 | 資料來源與業務意義 |
| :--- | :--- | :--- | :--- | :--- |
| `id` | `id` (`sequenceNo`) | `BIGINT` (`Long`) | `PK`, `IDENTITY` | 自動遞增序號，作為全系統與單一關聯流程的嚴格時序排序依據 |
| `event_id` | `eventId` | `VARCHAR(64)` | `NOT NULL`, `UNIQUE` | 領域事件唯一 UUID（同步對應 AMQP 1.0 `message-id`） |
| `correlation_id` | `correlationId` | `VARCHAR(64)` | `NOT NULL`, `INDEX` (`idx_event_logs_correlation_id`) | 跨聚合流程追蹤碼（SAGA 為 `sagaId`，單聚合預設為 `eventId`） |
| `aggregate_id` | `aggregateId` | `VARCHAR(64)` | `NOT NULL`, `INDEX` (`idx_event_logs_aggregate_id`) | 觸發事件的聚合根識別碼（如 `transferId`、`accountId`） |
| `event_name` | `eventName` | `VARCHAR(128)` | `NOT NULL` | 領域事件簡稱（如 `TransferRequestedEvent`，對應 `x-event-name`） |
| `destination` | `destination` | `VARCHAR(256)` | `NOT NULL` | 發送目標 AMQP 1.0 位址（依目前 Broker Profile 而定） |
| `priority` | `priority` | `INT` | `NOT NULL` | AMQP 1.0 優先級（`0–9`，常規 `4`、失敗／補償 `9`） |
| `payload` | `payload` | `VARCHAR(4000)` | `NOT NULL` | 事件本體經 Jackson 3 序列化後的完整 JSON 字串 |
| `occurred_at` | `occurredAt` | `TIMESTAMP` (`Instant`) | `NOT NULL` | 領域事件實際發生時間（UTC，取自 `DomainEvent.occurredAt()`） |
| `recorded_at` | `recordedAt` | `TIMESTAMP` (`Instant`) | `NOT NULL` | 背景執行緒寫入 `event_logs` 的時間（UTC） |

### 3.2 充血模型 `EventLogEntity`（無 `@Setter`、無外部 Mapper）

[EventLogEntity.java](../../src/main/java/com/example/amqp/infrastructure/persistence/eventlog/entity/EventLogEntity.java) 嚴格遵循專案充血持久化實體規範：
- **禁止 `@Setter`**：僅保留 `@Getter` 與 JPA 所需的 `protected EventLogEntity() {}`，確保事件歷程寫入後不可變（Append-Only）。
- **靜態工廠 `EventLogEntity.record(...)`**：取代外部 Mapper，集中封裝新歷程實體建立。
- **實例投影 `toView()`**：直接轉換為應用層唯讀載體 [EventLogSearchedView.java](../../src/main/java/com/example/amqp/application/contract/dto/EventLogSearchedView.java)，避免 `infrastructure/persistence/` 膨脹出多餘的 `*EntityMapper`。

---

## 4. 寫入端設計：為什麼採「單執行緒池 + `@Async` AOP」而非同步或 MQ？

### 4.1 解決原本同步寫入的兩大痛點
1. **拉長主業務交易與鎖持有時間**：JSON 序列化與 `INSERT INTO event_logs` 若在主交易內同步執行，會直接疊加於主請求延遲。
2. **故障耦合**：`event_logs` 屬稽核歷程表，其寫入抖動或異常不應反向導致合法核心業務回滾或阻斷 AMQP 1.0 事件派送。

### 4.2 非同步方案比較：執行緒池 + AOP vs. MQ 旁路訂閱（Wire Tap）

| 比較面向 | 方案 A（本專案採用）：單執行緒 FIFO 執行緒池 + Spring `@Async` AOP | 方案 B：透過 MQ 旁路訂閱（AMQP 1.0 Wire Tap Audit Queue） |
| :--- | :--- | :--- |
| **運作方式** | 主交易 `AFTER_COMMIT` 後呼叫受 Spring AOP 代理的 `@Async("eventLogTaskExecutor")` + `@Transactional(REQUIRES_NEW)` 方法於背景獨立寫入 | 在 Broker 額外建立 `event.audit.queue` 並以 `#` 綁定所有 Topic Exchange，由獨立 `@AmqpListener` 消費寫入 DB |
| **微服務基底負擔** | **零額外拓撲負擔**：微服務引入 `amqp-module` 開箱即用，無須額外維運 Audit Queue 與多條 `#` Binding | 每個微服務都需額外宣告 Audit Queue、DLQ 與 `#` 綁定，增加跨 Broker 拓撲差異 |
| **時序保序（`sequenceNo`）** | **嚴格保序**：固定單執行緒（`core=1, max=1`）依 FIFO 佇列順序寫入，單筆 SAGA 事件順序 100% 不亂序 | **跨 Exchange 不保證嚴格全域順序**：`transfer.topic` 與 `account.topic` 併發進同佇列可能微秒級亂序 |
| **Broker 故障與離線測試** | **完全獨立於 Broker**：即使 Broker 瞬斷仍留存本地事件軌跡；離線測試（無 Docker）100% 可測 | **強依賴 Broker**：Broker 斷線時連本地稽核紀錄也一起中斷 |
| **交易回滾防幽靈紀錄** | 僅在 `AFTER_COMMIT` 後排入任務 → **交易 Rollback 時為 0 筆** | 僅在 `AFTER_COMMIT` 後發 MQ → 交易 Rollback 時同樣為 0 筆 |
| **極端 JVM 崩潰風險** | Commit 後、背景落表前若 JVM 斷電可能漏記該筆稽核日誌（可接受；強一致需求應改採 Outbox） | Broker 持久化佇列可扛消費端重啟，但不防發送端 Commit 後斷電 |

### 4.3 演進邊界
- **單一微服務本地事件歷程（目前採用）**：單執行緒 FIFO 執行緒池 + `@Async` AOP + `AFTER_COMMIT`。
- **跨微服務集中式稽核服務（未來擴展）**：由獨立部署的 Audit Service 採用 **AMQP 1.0 Wire Tap** 訂閱各 Exchange 的 `#`。
- **100% 強一致投遞保證（未來升級）**：將 `event_logs` 擴充 `publish_status` 並於主交易內同步寫入，搭配背景排程或 CDC 升級為 **Transactional Outbox Pattern**。

---

## 5. 寫入端時序與關鍵實作細節

### 5.1 執行時序與交易邊界

```mermaid
sequenceDiagram
    participant Service as CommandService (@Transactional)
    participant Repo as *RepositoryAdapter
    participant Pub as DomainEventAmqpPublisher
    participant Asm as DomainEventAssembler
    participant Rec as EventLogRecorder (@Async AOP Proxy)
    participant Pool as event-log-1 (Single-Thread FIFO)
    participant Prod as AmqpMessageProducer

    Service->>Repo: save(aggregate)
    Repo->>Pub: publishAfterCommit(events)
    Pub->>Asm: toOutboundMessage(event)
    Note over Pub,Asm: 步驟 1：交易內先行組裝與路由檢核<br/>若缺路由立即拋錯並回滾主交易
    Pub->>Pub: registerSynchronization(AFTER_COMMIT)

    alt 主資料庫交易 Rollback
        Note over Pub,Prod: afterCommit() 不會觸發<br/>零幽靈 event_logs、零幽靈 AMQP 訊息
    else 主資料庫交易 Commit 成功
        Pub->>Rec: recordAll(outboundMessages)
        Rec-->>Pool: Spring @Async AOP 投遞至 FIFO 佇列（立即返回不阻塞）
        Pub->>Prod: send(outboundMessage)
        Note over Pub,Prod: 主執行緒無須等待 event_logs 寫入，直接派送 AMQP 1.0

        Pool->>Pool: @Transactional(REQUIRES_NEW) 獨立交易寫入 event_logs
        Note over Pool: 若背景寫入失敗，捕獲並記 ERROR 日誌，絕不影響主流程
    end
```

### 5.2 專用單執行緒池組態（`AmqpConfiguration`）

於 [AmqpConfiguration.java](../../src/main/java/com/example/amqp/config/config/AmqpConfiguration.java) 啟用 `@EnableAsync` 並建立 `eventLogTaskExecutor`：

| 參數 | 設定值 | 設計理由 |
| :--- | :--- | :--- |
| `corePoolSize` / `maxPoolSize` | `1` / `1` | 嚴格保證 FIFO 順序落表，避免多執行緒搶鎖導致 `sequenceNo` 時序錯亂 |
| `queueCapacity` | `1000` | 吸收瞬間流量突刺，確保主執行緒非阻塞提交 |
| `threadNamePrefix` | `"event-log-"` | 日誌與 Thread Dump 一眼辨識非同步稽核執行緒 |
| `waitForTasksToCompleteOnShutdown` | `true`（上限 `10s`） | 配合優雅停機，關閉前將已提交之事件日誌寫完 |
| `rejectedExecutionHandler` | `CallerRunsPolicy` | 極端背壓下由呼叫端降級同步寫入，避免靜默遺失稽核紀錄 |

### 5.3 AOP 代理、執行順序與套件歸屬要點
1. **避免 Spring AOP 自呼叫陷阱**：`EventLogRecorder` 為獨立 Bean，由 `DomainEventAmqpPublisher` 外部注入呼叫，必經 CGLIB Proxy 使 `@Async("eventLogTaskExecutor")` 與 `@Transactional(propagation = Propagation.REQUIRES_NEW)` 同時生效。
2. **先 `recordAsync` 後 `dispatchAll`**：即使 `dispatchAll(...)` 因 Broker 瞬斷拋出 `MessagePublishException`，本地 `event_logs` 仍已排入寫入作為排查軌跡；同時保證提交順序嚴格對齊 SAGA 因果順序。
3. **單向模組依賴**：`EventLogRecorder` 需讀取 `AmqpOutboundMessage` 與 `AmqpMessageHeaders`，因此置於 `infrastructure/messaging/recorder/`，維持 `messaging/ → persistence/` 單向依賴，並讓 `infrastructure/persistence/` 嚴格只保留 `entity/` 與 `repository/`。

---

## 6. 查詢端 CQRS 分層與 REST API 規格

### 6.1 六角形元件對照（嚴格對齊 `AGENTS.md` 十大命名）

| 分層 | 類別 | 職責 |
| :--- | :--- | :--- |
| **Presentation (Controller)** | `EventLogController` | 暴露唯讀 REST 查詢端點與 OpenAPI 3 文件標註 |
| **Presentation (Assembler)** | `EventLogResourceAssembler` | 轉換 Query 與 `EventLogSearchedView` → `EventLogRetrievedResource` |
| **Presentation (Resource Out)** | `EventLogRetrievedResource` | 純資料回應載體（`N + Ved + Resource`） |
| **Application (Port In)** | `ListEventLogsUseCase` | 應用層事件歷程查詢合約 |
| **Application (Query / View)** | `ListEventLogsQuery` / `EventLogSearchedView` | 查詢條件（`V + N + Query`）與唯讀投影（`N + Searched + View`） |
| **Application (Service)** | `EventLogQueryService` | `@Transactional(readOnly = true)` 唯讀查詢調度 |
| **Application (Port Out)** | `EventLogRepositoryPort` | 持久化查詢出站合約（不暴露 JPA Entity） |
| **Infrastructure (Adapter)** | `EventLogRepositoryAdapter` | package-private `@Component`，呼叫 `EventLogJpaRepository` 並透過 `EventLogEntity::toView` 回傳投影 |

### 6.2 REST API 端點規格

#### 1. 查詢全系統領域事件歷程
- **Endpoint**：`GET /api/event-logs`
- **行為**：依自增序號 `id`（`sequenceNo`）遞增回傳 `event_logs` 全部事件。

#### 2. 依關聯追蹤識別碼查詢單一流程時間軸
- **Endpoint**：`GET /api/event-logs/correlation/{correlationId}`
- **行為**：依 `correlation_id` 索引篩選並依 `id` 遞增回傳同一流程（如單筆轉帳 `sagaId`）跨聚合完整事件時間軸。
- **範例 Response（HTTP `200 OK`）**：
  ```json
  [
    {
      "sequenceNo": 3,
      "eventId": "9f6e1a70-8d24-4a31-9c2d-7e91c7d41001",
      "correlationId": "a1b2c3d4-0000-4000-8000-000000000001",
      "aggregateId": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
      "eventName": "TransferRequestedEvent",
      "destination": "/exchanges/transfer.topic/transfer.requested",
      "priority": 4,
      "payload": "{\"eventId\":\"...\",\"transferId\":\"...\",\"sagaId\":\"...\",\"fromCustomerId\":\"USER-A1\",\"toCustomerId\":\"USER-B1\",\"amount\":3000,\"occurredAt\":\"2026-12-22T12:00:00Z\"}",
      "occurredAt": "2026-12-22T12:00:00Z",
      "recordedAt": "2026-12-22T12:00:00.015Z"
    }
  ]
  ```

#### 3. H2 Console 直接 SQL 檢核（開發除錯）
存取 `http://localhost:8080/h2-console`（JDBC URL：`jdbc:h2:mem:testdb`、User：`sa`、密碼空白）：
```sql
SELECT ID, CORRELATION_ID, EVENT_NAME, PRIORITY, DESTINATION, OCCURRED_AT, RECORDED_AT
FROM EVENT_LOGS
ORDER BY ID;
```

---

## 7. 測試與驗證策略（零 `Thread.sleep`、零 Flaky）

1. **AOP 代理與執行緒池裝配驗證**（[AmqpModuleApplicationTests.java](../../src/test/java/com/example/amqp/AmqpModuleApplicationTests.java)）：
   - 斷言 `AopUtils.isAopProxy(eventLogRecorder)` 為 `true`，確認 `@Async` / `@Transactional` 代理已生效。
   - 斷言 `eventLogTaskExecutor` 的 `corePoolSize == 1`、`maxPoolSize == 1`、`threadNamePrefix == "event-log-"`。
2. **單執行緒 FIFO 屏障同步驗證**（[TransferSagaIntegrationTest.java](../../src/test/java/com/example/amqp/infrastructure/adapter/TransferSagaIntegrationTest.java)）：
   - 利用單執行緒池 FIFO 特性，以 `eventLogTaskExecutor.submit(() -> { }).get(5, TimeUnit.SECONDS)` 作為確定性屏障，無需 `Thread.sleep` 即可驗證正向 5 筆、補償 7 筆（含 Priority `9`）嚴格時序，以及主交易 Rollback 時 `event_logs` 精準為 0 筆。
