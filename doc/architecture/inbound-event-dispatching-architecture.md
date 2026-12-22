# 入站事件分派架構規範（Scoped Inbound Event Dispatching Architecture）

> **文件定位**：從系統架構、邊界隔離、品質屬性與演進治理角度，闡述 `amqp-module` 通用 AMQP 1.0 入站策略分派器（**Scoped per SAGA / Queue**）的設計原則與架構約束。  
> **詳細實作設計**：[inbound-event-dispatcher-design.md](../design/inbound-event-dispatcher-design.md)  
> **相關架構準則**：[amqp-orchestration-vs-choreography.md](./amqp-orchestration-vs-choreography.md)｜[event-architecture-design.md](../design/event-architecture-design.md)

---

## 1. 架構驅動力與邊界原則

在事件驅動微服務中，入站監聽器同時面對兩種典型場景：
1. **單一事件消費者**（例如通知服務只訂閱 `InvoiceIssuedEvent`）：直接於 Listener 轉 Command 呼叫 UseCase 最為簡潔，**不應強迫套用策略分派器**。
2. **多事件協調佇列（特別是 SAGA 參與／回覆佇列）**：同一個 Queue 必須依 `x-event-name` 分派 3～5 種以上的正向、失敗與補償事件。若以 `if-else` 硬編碼於 Listener，容易膨脹且違反開放封閉原則（OCP）；但若將全系統所有業務塞進「單一全域 God-Dispatcher Bean」，則會破壞 Bounded Context 隔離。

因此，本架構採行 **Scoped Dispatcher 原則**：
- `amqp-module` 提供**純通用、無全域單例狀態**的 `InboundEventHandler` 與 `InboundEventDispatcher` 元件；
- **每一個 SAGA 或多事件佇列各自建立專屬邊界的 `InboundEventDispatcher` 實例**，並透過專屬標記子介面（例如 `TransferSagaReplyEventHandler`、`AccountSagaEventHandler`）在**編譯期即完成邊界隔離**。

---

## 2. 六角形架構邊界與依賴規則

```mermaid
flowchart LR
    Broker["AMQP 1.0 Broker (External)"]

    subgraph Presentation["Presentation Layer (Inbound Adapters)"]
        L1["TransferSagaReplyAmqpListener"]
        D1["Scoped Dispatcher (transfer.saga.reply.queue)"]
        H1["TransferSagaReplyEventHandler (僅轉帳 SAGA 策略)"]

        L2["AccountSagaAmqpListener"]
        D2["Scoped Dispatcher (account.saga.queue)"]
        H2["AccountSagaEventHandler (僅帳戶 SAGA 策略)"]

        L3["Single-Event Listener (一般單事件 EDA)"]
        ACL["Resource Assembler (防腐層)"]
    end

    subgraph Application["Application Layer"]
        UC["Inbound Ports (UseCases)"]
    end

    subgraph Domain["Domain Layer (Pure Java)"]
        Agg["Aggregate Roots / DomainEvents"]
    end

    Broker --> L1 --> D1 --> H1 --> ACL --> UC --> Agg
    Broker --> L2 --> D2 --> H2 --> ACL
    Broker --> L3 --> ACL
```

### 架構護欄（Architectural Guardrails）

| 元件 | 允許職責 | 嚴格禁止 |
| :--- | :--- | :--- |
| **`InboundEventDispatcher`** | 作為單一 SAGA / 佇列邊界內的 O(1) 策略分派器，管理該邊界內之事件映射與未知事件拒收 | **禁止註冊為全系統單一全域 Bean**；禁止耦合具體業務 UseCase 或資料庫 |
| **Scoped 標記子介面**（如 `TransferSagaReplyEventHandler`） | 鎖定策略歸屬之 SAGA 邊界，由 Spring 依型別自動隔離收集 | 禁止跨 SAGA 共用同一標記子介面 |
| **Thin Multi-Event `@AmqpListener`** | 訂閱單一佇列並 1 行委派給專屬 `InboundEventDispatcher` | 禁止撰寫業務 `if-else` 分支或跨佇列混用分派器 |
| **Single-Event `@AmqpListener`** | 直接透過防腐層 Assembler 呼叫單一 UseCase | 不必為了形式一致硬套 Dispatcher |
| **Domain Layer** | 封裝純 Java 領域規則與事件 | 禁止引入任何 AMQP、Jackson 多型註解或分派器依賴 |

---

## 3. 核心決策權衡（ADR）

### 3.1 為何捨棄「全域單一 Dispatcher」，改採「Scoped per SAGA Dispatcher」？
- **編譯期邊界隔離**：透過專屬子介面，Spring DI 在組裝時只會把 `List<TransferSagaReplyEventHandler>` 注入 `TransferSagaReplyAmqpListener`，把錯誤 SAGA 的 Handler 塞進去會直接編譯失敗。
- **高內聚與獨立測試**：單元測試單一 SAGA Listener 時，只需準備該 SAGA 專屬的 3～5 條策略，完全不受系統其他模組影響。
- **天然支援同名事件多佇列扇出**：不同 SAGA／佇列各自擁有獨立 `Map<String, InboundEventHandler>`，即便兩個佇列都消費同一個事件名稱，也各自獨立分派、絕不衝突。

### 3.2 雙軌策略粒度（宣告式 `of(...)` vs. 獨立策略類別）
同一條 SAGA 邊界內，兩種實作方式可自由混用並被 Spring 自動聚合：
- **宣告式（`XxxEventHandler.of(eventName, resource -> ...)`）**：適合單行轉發（Assembler → UseCase），讓同一個 SAGA 的所有狀態轉換規則集中一覽，維持編排全景可讀性。
- **獨立類別（`class MyHandler implements XxxEventHandler`）**：適合入站防呆較複雜、跨模組插件或具多個依賴的策略，可隨時無痛由宣告式升級為獨立類別。

---

## 4. 非功能性品質屬性與治理準則

| 品質屬性 | 架構機制 | 效益 |
| :--- | :--- | :--- |
| **啟動期 Fail-Fast** | 單一邊界內重複註冊相同 `eventName` 立即拋出 `IllegalStateException` | 杜絕路由靜默覆蓋 |
| **無鎖高併發** | 建構期凍結為不可變 `Map.copyOf(...)`，執行期純唯讀 O(1) 查找 | 天然支援 `@AmqpListener` 多執行緒併發消費 |
| **毒藥訊息隔離** | 缺少或未註冊 `x-event-name` 統一拋出 `AmqpRejectAndDontRequeueException` | 配合 `default-requeue-rejected: false`（正式環境建議接 DLX）避免阻塞佇列 |
| **演進治理** | 單事件消費直接寫薄 Listener；多事件／SAGA 佇列即建立專屬標記子介面 + Scoped `InboundEventDispatcher` | 兼顧簡潔與長期 OCP 擴充性 |
