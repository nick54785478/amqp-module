# AMQP 訊息優先級（Message Priority）知識手冊

> **適用範圍**：Spring Boot 4.2.0 通用 AMQP 1.0（`spring-boot-starter-amqp` / Apache Qpid ProtonJ2）  
> **關聯程式碼**：`EventPriority`、`BaseEvent`、`AmqpMessageProducer`

---

## 1. 什麼是 AMQP Message Priority？

**AMQP Message Priority（訊息優先級）** 是 AMQP 協定內建的排程提示機制，允許發送端為單筆訊息標記重要程度；當佇列中出現**訊息堆積（Backlog）**時，Broker 會優先將高優先級的訊息派送給消費端，達到「緊急事件插隊處理」的效果。

### 常見適用場景
- **高優先級（`HIGH`）**：OTP 驗證碼、付款異常通知、系統緊急告警、即時互動指令。
- **一般優先級（`NORMAL`）**：一般訂單狀態更新、標準業務事件。
- **低優先級（`LOW`）**：行銷推播、批次報表彙整、非即時資料同步。

> **關鍵前提**：優先級只有在**「生產速度 > 消費速度、佇列已有訊息排隊等待」**時才會發揮作用。如果消費端隨到隨消（佇列內幾乎沒有積壓），所有訊息都會立即被處理，優先級不會影響派送順序。

---

## 2. OASIS AMQP 1.0 協定規格

依據 **OASIS AMQP 1.0** 標準，優先級欄位定義在訊息的 **Header Section**（而非 Application Properties）：

| 欄位屬性 | 規範說明 |
| :--- | :--- |
| **所在區塊** | AMQP 1.0 Message `Header` Section → `priority` |
| **資料型別** | `ubyte`（0–255），業界實務與 Spring AMQP / JMS 慣例採用 **0–9** |
| **排序方向** | **數值越大越優先**（`9` 最高、`0` 最低） |
| **協定預設值** | **`4`**（若發送端未指定 `priority`，Broker 視為 `4`） |

> **常見陷阱（方向相反）**：許多資料庫排程表（例如 Transactional Outbox 的 `priority_rank`）習慣設計為「數值越小越優先」（搭配 SQL `ORDER BY priority_rank ASC`），與 AMQP 1.0 的「數值越大越優先」正好相反。整合時務必統一語意或明確轉換，避免高低優先級顛倒。

---

## 3. 各 AMQP 1.0 Broker 實作差異（方案 B 跨 Broker 對照）

本專案採用通用 AMQP 1.0（方案 B），程式碼透過標準 Header 傳遞 `priority`，但不同 Broker 對優先級的底層排程實作存在明顯差異：

| Broker / 佇列類型 | 支援程度 | 實際行為與注意事項 |
| :--- | :--- | :--- |
| **RabbitMQ 4.0–4.2<br>Quorum Queue**（本專案預設） | 兩階分桶<br>（免額外參數） | • 原生預設啟用，**不需要**設定 `x-max-priority`。<br>• 內部將優先級歸納為兩個桶：**高優先級（`priority > 4`）** 與 **一般優先級（`priority <= 4`，預設 `4`）**。<br>• 堆積時約以 **2:1 比例**交錯派送高優先級與一般訊息，兼顧插隊效率且避免一般訊息遭到餓死（Starvation）。 |
| **RabbitMQ 4.3+<br>Quorum Queue** | 嚴格多階<br>（0–31） | • 從 4.3 起取消 2-bucket 限制，改支援最多 32 階（`0–31`）嚴格優先級派送，未指定時預設仍為 `4`。 |
| **RabbitMQ<br>Classic Queue** | 嚴格多階<br>（需預先宣告） | • 建立佇列時必須設定 `x-max-priority`（官方建議不超過 `5`–`10`）。<br>• 每增加一階都會佔用額外內部子佇列記憶體與 CPU 排程成本，不建議直接開到 `255`。 |
| **ActiveMQ Artemis** | 嚴格十階<br>（0–9） | • 原生支援 `0–9` 優先級排序，堆積時嚴格優先派送數值較高者。 |
| **Azure Service Bus** | **不支援** | • 單一 Queue 內不支援依 Message Priority 插隊；微軟官方建議拆分為多條 Queue 或 Topic Subscription 分流處理。 |

---

## 4. 運作機制與 Link Credit（Prefetch）陷阱

```mermaid
flowchart LR
    P1["Producer (HIGH = 9)"] --> Q["Broker Queue (Backlog)"]
    P2["Producer (LOW = 1)"] --> Q
    Q -->|"1. 依優先級排序派送"| C["Consumer Receiver Link (initial-credits)"]
    C -->|"2. 本機緩衝區依序 FIFO 消化"| App["ConsumeMessageUseCase"]
```

### 為什麼設了 `HIGH` 卻感覺沒有立刻插隊？

AMQP 1.0 採用基於 **Link Credit** 的流控機制（對應 `spring.amqp.listener.initial-credits`）：

1. 若 `initial-credits` 設得過大（例如 `100` 或 `500`），Broker 會在消費端剛連線或有空檔時，一口氣把大量低優先級訊息預先推送到 Consumer 的記憶體緩衝區。
2. 此時即使有新的 `HIGH` 優先級訊息抵達 Broker 並排到佇列最前端，它也必須等 Consumer 先消化完本機緩衝區裡已拉取的低優先級訊息，才能取得下一個 Credit 被派送。

**調校建議**：
- 若業務重視「高優先級即時插隊」，應將 `spring.amqp.listener.initial-credits` 調低（例如 `5`–`20`），讓未處理訊息盡量留在 Broker 端排序，而非提前囤積在單一 Consumer 記憶體內。
- 相反地，若重視最高吞吐量且不在意些微插隊延遲，再適度調高 `initial-credits`。

---

## 5. 本專案（`amqp-module`）的實作設計

本專案以三層級列舉對齊 AMQP 1.0 規格與 RabbitMQ Quorum Queue 的門檻值 `4`：

### 5.1 優先級列舉（`EventPriority`）

位於 [EventPriority.java](../../src/main/java/com/example/amqp/application/contract/event/EventPriority.java)：

| 列舉值 | AMQP 1.0 數值 | 在 RabbitMQ 4.0–4.2 Quorum Queue 歸類 | 適用場景 |
| :--- | :---: | :--- | :--- |
| `EventPriority.HIGH` | `9` | 高優先級（`> 4`） | 驗證碼、緊急告警、高即時性事件 |
| `EventPriority.NORMAL` | `4` | 一般優先級（預設門檻 `4`） | 一般業務事件（預設值） |
| `EventPriority.LOW` | `1` | 一般優先級（`<= 4`）；Artemis / RMQ 4.3+ 為低優先級 | 批次報表、行銷推播、背景同步 |

### 5.2 事件契約與發送端對應

1. **事件定義（`BaseEvent`）**：實作 [BaseEvent.java](../../src/main/java/com/example/amqp/application/contract/event/BaseEvent.java) 時預設為 `EventPriority.NORMAL`，僅需於高／低優先級事件覆寫 `priority()`：
   ```java
   public record OtpRequestedEvent(
           String eventId,
           String targetId,
           String code
   ) implements BaseEvent {
       @Override
       public EventPriority priority() {
           return EventPriority.HIGH;
       }
   }
   ```
2. **發布呼叫（`MessagePublisherPort`）**：
   ```java
   messagePublisherPort.publish(new PublishMessageCommand(otpRequestedEvent));
   ```
3. **協定層寫入（`AmqpMessageProducer`）**：[AmqpMessageProducer.java](../../src/main/java/com/example/amqp/infrastructure/messaging/producer/AmqpMessageProducer.java) 透過 Spring AMQP 4.2 的 `AmqpClient` Fluent API 呼叫 `.priority(payload.priority().value())`，將優先級直接寫入 AMQP 1.0 Header Section。

---

## 6. 架構選型：單 Queue Priority vs. 多 Queue 分流

| 考量維度 | 方案一：單一 Queue + `EventPriority` | 方案二：拆分為多條 Queue（如 `high.queue` / `low.queue`） |
| :--- | :--- | :--- |
| **建置與維運成本** | 低（單一 Queue、單一 Listener） | 中（需維護多組 Queue、Binding 與 Listener） |
| **長耗時任務隔離** | **弱**（若低優先級單筆耗時 30 秒，仍會暫時佔用 Consumer 執行緒） | **強**（高優先級可獨立配置專屬 Consumer 與執行緒池，完全不受低優先級拖累） |
| **跨 Broker 一致性** | 受限於 Broker 實作（Azure Service Bus 不支援） | **100% 一致**（所有 AMQP 1.0 Broker 皆支援） |
| **適用時機** | 單筆處理耗時短且相近、僅需在尖峰堆積時適度插隊 | 處理耗時差異懸殊、需獨立 SLA／擴容，或未來可能部署於 Azure Service Bus |

### 實務建議 Checklist
1. **保持階數精簡**：3 階（`HIGH` / `NORMAL` / `LOW`）已滿足絕大多數業務需求，避免無意義地細分 10 階以上。
2. **注意順序語意**：啟用優先級插隊即代表放棄單一佇列的嚴格 FIFO 順序；若同一 `targetId` 的事件有嚴格先後依賴，不應混用不同優先級。
3. **搭配適當的 `initial-credits`**：避免過大預取緩衝抵銷 Broker 端的優先級排序效果。
4. **評估餓死風險（Starvation）**：在嚴格優先級 Broker（Artemis、RabbitMQ 4.3+、Classic Queue）上，若持續湧入大量 `HIGH` 訊息，`LOW` 訊息可能長期無法被消費，應搭配監控佇列滯留時間（Age of Oldest Message）告警。
