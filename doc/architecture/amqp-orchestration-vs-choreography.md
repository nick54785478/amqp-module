# 架構準則：AMQP 1.0 交換機拓撲與編排（Orchestration）vs. 編舞（Choreography）選型指南

> **文件定位**：團隊分散式流程與 AMQP 1.0 訊息拓撲架構參考準則（Architecture Guideline）  
> **搭配閱讀**：[event-architecture-design.md](../design/event-architecture-design.md)｜[inbound-event-dispatcher-design.md](../design/inbound-event-dispatcher-design.md)｜[saga-domain-event-example.md](../design/saga-domain-event-example.md)

---

## 1. 核心觀念釐清：Exchange 不是區分編排與編舞的標準

實務上常見一個誤解：「有使用 RabbitMQ Exchange 就是編排（Orchestration），沒用 Exchange 才是編舞（Choreography）」。**事實上正好相反。**

區分編排與編舞的真正分界線不在底層是否經過 Exchange，而在於兩個架構本質問題：
1. **流程控制權在誰手上？**（由單一協調者集中推進狀態機，或分散由各服務自主反應）
2. **傳遞的訊息語意是什麼？**（下達「你現在要做 X」的 **Command**，或宣告「Y 已經發生」的 **Event**）

- **編舞（Choreography）**：
  - 反而**高度依賴 Topic / Fanout Exchange** 進行發布／訂閱（Pub/Sub）廣播。
  - 各參與服務只將不可變的**領域事實（Domain Event）**發往自己的 Topic Exchange，**完全不知道下游有誰監聽**；任何新服務只需新增 Queue 與 Binding 即可獨立加入流程。
- **編排（Orchestration）**：
  - 由單一中央協調者（Orchestrator）掌控完整狀態機與補償順序。
  - 多半直接點對點將**明確指令（Command）**送往目標服務的專屬 Queue（如 AMQP 1.0 位址 `/queues/<service>.command.queue`），並由專屬 Reply Queue 回收結果，**不必然需要 Topic Exchange 廣播**。

---

## 2. 三種分散式流程模式完整比較

| 比較維度 | 純編舞（Choreography） | 純編排（Orchestration） | 事件驅動混合式（Event-Based Orchestration，本專案採行） |
| :--- | :--- | :--- | :--- |
| **流程控制權** | 分散於各參與服務，無單一總控者 | 集中於中央 Orchestrator 狀態機 | 集中於主聚合根狀態機（如 `Transfer`） |
| **訊息語意** | 全面使用 **Event**（過去式事實） | 下發 **Command**（祈使句指令）＋回收 Reply | 協調端與參與端皆發布不可變 **Domain Event** |
| **典型 AMQP 1.0 位址** | `/exchanges/<domain>.topic/<routing.key>`（Pub/Sub 扇出） | `/queues/<target>.command.queue`（點對點直送） | 全面走 `/exchanges/<domain>.topic/<routing.key>`，由專屬 Queue 訂閱推進 |
| **服務間耦合度** | **極低**：上游不知下游存在，易於新增旁路消費者 | **中**：協調者需知道所有下游指令契約與佇列 | **低至中**：狀態機可視可控，同時保有 Topic 多訂閱擴充彈性 |
| **流程可視性與除錯** | 較差（步驟多時易形成「彈珠台」式隱式鏈路） | **極佳**（單一處即可讀懂完整狀態轉換與補償邏輯） | **佳**（主聚合根即為狀態機真相來源 + `event_logs` 全鏈路時間軸） |
| **多步驟補償難度** | 高（3 步以上補償容易產生循環依賴） | **低**（協調者精準控制補償順序與重試） | **低**（主聚合根控管補償起點與收斂終點，且支援 Topic 扇出並行補償） |
| **最適合步驟規模** | 2～3 步簡單正向聯動、旁路通知／稽核 | 複雜多步驟、含條件分支與補償退款之關鍵交易 | 兼具**核心交易補償可控性**與**外部服務解耦訂閱**之微服務流程 |

---

## 3. 三種模式拓撲對照圖

### 3.1 純編舞（Choreography — Topic Exchange 自主接力）

```mermaid
flowchart LR
    SvcA["Service A"] -->|Event A| ExA["a.topic (Topic Exchange)"]
    ExA --> Q_B["service-b.queue"]
    ExA --> Q_Audit["audit.queue (旁路訂閱)"]
    Q_B --> SvcB["Service B"]
    SvcB -->|Event B| ExB["b.topic (Topic Exchange)"]
    ExB --> Q_C["service-c.queue"]
    Q_C --> SvcC["Service C"]
```

### 3.2 純編排（Orchestration — 點對點 Command Queue）

```mermaid
flowchart LR
    Orch["Saga Orchestrator"] -->|"Command 1 (Point-to-Point)"| CmdB["/queues/service-b.cmd"]
    Orch -->|"Command 2 (Point-to-Point)"| CmdC["/queues/service-c.cmd"]
    CmdB --> SvcB["Service B"]
    CmdC --> SvcC["Service C"]
    SvcB -->|Reply| ReplyQ["/queues/saga.reply"]
    SvcC -->|Reply| ReplyQ
    ReplyQ --> Orch
```

### 3.3 事件驅動混合式（Event-Based Orchestration — 本專案 `amqp-module` 採行）

```mermaid
flowchart LR
    Transfer["Transfer Aggregate (狀態機中心)"] -->|TransferRequested / Debited / CompensationStarted| ExT["transfer.topic (Topic Exchange)"]
    ExT --> AccQ["/queues/account.saga.queue"]
    ExT -.->|未來旁路零修改擴充| NotifyQ["/queues/notification.queue"]
    AccQ --> Account["Account Aggregate"]
    Account -->|AccountDebited / Credited / Failed / Refunded| ExA["account.topic (Topic Exchange)"]
    ExA --> ReplyQ["/queues/transfer.saga.reply.queue"]
    ReplyQ --> Transfer
```

---

## 4. `amqp-module` 如何同時支撐兩種模式

本專案的基礎設施元件在設計上刻意保持**對編排與編舞皆中立且雙向相容**：

1. **雙軌出站契約（[event-architecture-design.md](../design/event-architecture-design.md)）**：
   - **`DomainEvent` 路徑**（經 `DomainEventAmqpPublisher` → `DomainEventAssembler` → Topic Exchange）：天然服務**編舞**與**事件驅動編排**，於資料庫 `AFTER_COMMIT` 後自動送出，並同交易寫入 `event_logs` 歷程表。
   - **`BaseEvent` 路徑**（經 `MessagePublisherPort` → 任意 `/queues/...` 或 `/exchanges/...`）：可直接點對點派發**編排指令（Command）**或非同步通知任務。
2. **複合鍵入站策略工廠（[inbound-event-dispatcher-design.md](../design/inbound-event-dispatcher-design.md)）**：
   - `InboundEventDispatcher` 採用 **`(queue, eventName)` 複合鍵**，既能支援**編舞**下同一個事件扇出至多個不同 Queue 各自觸發不同策略，也能守護**編排**回覆佇列的邊界隔離。
   - 單一協調者的狀態轉換規則可集中宣告（保留編排全景可讀性）；跨模組旁路消費者則可直接新增獨立 `InboundEventHandler` Bean 自動掛載（落實編舞 OCP 擴充）。
3. **補償高優先級插隊（[amqp-priority.md](../knowledge/amqp-priority.md)）**：
   - 不論採編排或編舞，皆可於 `application.yml`（`app.amqp.domain-events.priorities`）將異常與補償事件設為 AMQP 1.0 優先級 `9`，加速釋放被鎖定資源。

---

## 5. 團隊架構選型決策準則（Decision Checklist）

當團隊基於 `amqp-module` 設計新的跨聚合或跨微服務流程時，可依下表快速拍板：

| 判斷問題 | 建議模式 | 對應 `amqp-module` 作法 |
| :--- | :--- | :--- |
| 流程僅為「主事件發生後，觸發 1～N 個互不相依的旁路動作」（如寄信、更新搜尋索引、記稽核），**無須跨服務補償**？ | **純編舞（Choreography）** | 上游發布 `DomainEvent` 至 Topic Exchange；各下游各自建 Queue 訂閱並實作獨立 `InboundEventHandler` Bean |
| 流程包含 **2 步以上具先後依賴的關鍵交易**，且後步失敗必須**明確補償前步**（如扣款後入帳失敗須退款），同時希望未來保留旁路擴充彈性？ | **事件驅動混合式（Event-Based Orchestration，預設推薦）** | 建立專屬流程聚合根掌管狀態機，透過 Topic Exchange 傳遞 `DomainEvent`，並由 `event_logs` 追蹤全鏈路 `correlationId` |
| 流程高度集中、需嚴格控制指令格式且明確不對外廣播（如呼叫單一外部閘道或批次排程派工）？ | **純編排（Point-to-Point Orchestration）** | 協調服務透過 `MessagePublisherPort` 發送 `BaseEvent` 指令至目標 `/queues/<target>.cmd` |
