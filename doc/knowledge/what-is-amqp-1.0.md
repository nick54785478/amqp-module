# 什麼是 AMQP 1.0 協議？（AMQP 1.0 核心概念與實作對照手冊）

> **標準規範**：OASIS AMQP 1.0 / ISO/IEC 19464  
> **適用範圍**：Spring Boot 4.2.0 通用 AMQP 1.0（`spring-boot-starter-amqp` / `spring-amqp-client` / Apache Qpid ProtonJ2）  
> **搭配閱讀**：[amqp-priority.md](./amqp-priority.md)｜[amqp-1.0-design.md](../design/amqp-1.0-design.md)｜[multi-broker-migration-guide.md](../guide/multi-broker-migration-guide.md)｜[amqp-retry-dlq-reconnect-design.md](../design/amqp-retry-dlq-reconnect-design.md)

---

## 1. 什麼是 AMQP 1.0？

**AMQP（Advanced Message Queuing Protocol）1.0** 是由 OASIS 制定、並成為 **ISO/IEC 19464 國際標準** 的開放式企業級非同步訊息傳輸協議，旨在讓不同程式語言、不同作業系統與不同廠商的訊息代理（Message Broker）之間能以統一的二進位線路協議安全、可靠地交換訊息。

### 核心設計哲學：純粹的「傳輸層線路協議（Wire-Level Protocol）」

與早期 AMQP 0-9-1 最大的不同在於，**AMQP 1.0 刻意將「傳輸協議」與「Broker 內部拓撲模型」徹底解耦**：

- **不綁定特定 Broker 模型**：AMQP 1.0 規格中**沒有**規定 Broker 內部必須實作 Exchange、Binding 或特定 Queue 類型，也不定義 `queue.declare` / `exchange.declare` 等管理命令。
- **只定義對等節點間如何可靠搬運訊息**：任何支援 AMQP 1.0 的 Client（如本專案使用的 Apache Qpid ProtonJ2），只要指定目標位址（Address），就能以同一套二進位協議對接 **RabbitMQ 4.x**、**Apache ActiveMQ Artemis**、**Azure Service Bus**、**ActiveMQ Classic**、**Solace PubSub+** 或 **Apache Qpid Broker-J**。
- **真正實現 Broker-Agnostic（無廠商綁定）**：微服務程式碼只需針對標準位址、Header、Application Properties 與 Settlement 編寫，切換底層 MQ 時只需調整外部設定檔與拓撲，無需重寫 Java 程式碼。

---

## 2. AMQP 1.0 vs. AMQP 0-9-1：為什麼兩者完全不同？

許多開發者初次接觸 AMQP 1.0 時，容易誤以為它只是 AMQP 0-9-1 的小幅升級版；事實上，兩者在架構層級與設計目標上有根本差異：

| 比較面向 | AMQP 0-9-1（傳統 RabbitMQ 常用） | AMQP 1.0（ISO/IEC 19464 國際標準） |
| :--- | :--- | :--- |
| **協議定位** | 同時定義線路協議與 **Broker 內部模型**（強制 Exchange + Binding + Queue） | 純粹的 **對等（Peer-to-Peer）傳輸層線路協議**，不限定 Broker 內部實作 |
| **拓撲管理命令** | 協議內建 `exchange.declare`、`queue.declare`、`queue.bind`（如 `RabbitAdmin`） | **不含拓撲宣告命令**；Queue / Topic / Filter 需透過 Broker 管理介面、CLI、IaC 或設定檔建立 |
| **跨 Broker 互通性** | 低（實務上幾乎等同 RabbitMQ 專屬生態） | **高**（RabbitMQ 4.x、ActiveMQ Artemis、Azure Service Bus、Solace、Qpid 皆原生支援） |
| **流控機制（Flow Control）** | Channel 層 `basic.qos`（Prefetch Count） | **Link 層 Credit 信用額度機制**（細粒度、支援雙向背壓） |
| **訊息結算結果（Disposition）** | `basic.ack` / `basic.nack` / `basic.reject` | 標準化 Outcomes：**`ACCEPTED`**、**`REJECTED`**、**`RELEASED`**、**`MODIFIED`** |
| **訊息結構** | 固定 Properties + Headers + Body | 嚴謹分區（Header / Annotations / Properties / Application Properties / Data / Footer） |
| **Spring 生態對應** | `spring-rabbit`（`RabbitTemplate`、`@RabbitListener`、`RabbitAdmin`） | Spring Boot 4.2 **`spring-boot-starter-amqp`**（`AmqpClient`、`@AmqpListener`、Qpid ProtonJ2） |

---

## 3. AMQP 1.0 核心架構與多工傳輸模型

AMQP 1.0 將通訊節點抽象為四層階層結構，讓單一 TCP/TLS 連線能高效率承載多條獨立的發送與接收通道：

```mermaid
flowchart LR
    subgraph App["Container A（Microservice / Qpid ProtonJ2）"]
        subgraph Conn["Connection（單一 TCP 5672 或 TLS 5671 + 心跳）"]
            subgraph Sess["Session（雙向邏輯通道 + 視窗流控）"]
                SL["Sender Link\n(Target: transfer.topic)"]
                RL1["Receiver Link 1\n(Source: account.saga.queue\nCredit: initial-credits)"]
                RL2["Receiver Link 2\n(Source: demo.message.queue)"]
            end
        end
    end

    subgraph Broker["Container B（AMQP 1.0 Broker：RabbitMQ 4.x / Artemis / Azure SB）"]
        T["Address / Exchange / Topic"]
        Q1["Queue 1"]
        Q2["Queue 2"]
    end

    SL -->|"TRANSFER Frame"| T
    Q1 -->|"TRANSFER Frame（受 Credit 節制）"| RL1
    RL1 -.->|"FLOW (Credit) / DISPOSITION (ACCEPT/REJECT)"| Q1
    Q2 -->|"TRANSFER Frame"| RL2
```

| 階層 | 英文名稱 | 職責說明 |
| :--- | :--- | :--- |
| **1. 容器** | `Container` | 通訊的實體進程（例如一個 Spring Boot 微服務實例或一個 Broker 節點），具唯一 `container-id`。 |
| **2. 連線** | `Connection` | 兩個 Container 之間的實體網路連線（TCP `5672` 或 AMQPS/TLS `5671`），負責認證（SASL）、幀大小協商與心跳逾時（`idle-timeout`）。 |
| **3. 工作階段** | `Session` | 建立於 Connection 內的雙向邏輯多工通道，提供 Session 層級的傳輸視窗（Incoming / Outgoing Window）與序號管理。 |
| **4. 鏈路** | `Link` | **訊息實際流動的單向通道**：<br>• **Sender Link**：由本地發往目標位址（`Target`）<br>• **Receiver Link**：從來源位址（`Source`）拉取／接收訊息<br>每條 Link 獨立擁有自己的 **Link Credit 流控** 與 **結算狀態（Settlement）**。 |

---

## 4. AMQP 1.0 標準訊息結構（Message Format）

AMQP 1.0 將一筆完整訊息清楚劃分為多個標準區段（Sections），將「傳輸控制」、「系統追蹤」與「業務資料」職責徹底分離：

```text
+-------------------------------------------------------------------+
| 1. Header（傳輸層標頭，可於每一跳更新）                              |
|    durable (是否持久化) | priority (0–9) | ttl | delivery-count    |
+-------------------------------------------------------------------+
| 2. Delivery Annotations（單跳基礎設施註解）                          |
+-------------------------------------------------------------------+
| 3. Message Annotations（端到端基礎設施註解，如排程時間 / 分區鍵）     |
+-------------------------------------------------------------------+
| 4. Properties（不可變標準屬性）                                      |
|    message-id | correlation-id | to | reply-to | content-type     |
+-------------------------------------------------------------------+
| 5. Application Properties（應用自訂標頭，可供 Broker SQL Filter 篩選）|
|    x-event-name | x-correlation-id | x-saga-id | x-target-id ...  |
+-------------------------------------------------------------------+
| 6. Application Data（實際訊息酬載 Payload：JSON / Binary / Value）   |
+-------------------------------------------------------------------+
| 7. Footer（訊息尾部，如雜湊校驗或數位簽章）                           |
+-------------------------------------------------------------------+
```

> **架構關鍵洞察**：將路由與追蹤中繼資料（如 `x-event-name`、`x-saga-id`）放在 **`Application Properties`**，可讓 Broker（例如 ActiveMQ Artemis 與 Azure Service Bus）直接對標頭做 SQL-92 Filter 過濾，且消費端無需反序列化 Body 即可進行路由分派，同時讓 Domain Model 維持 100% 純淨。

---

## 5. 流控機制（Link Credit）與傳遞語意（Delivery Guarantees）

### 5.1 信用額度流控（Link Credit / Backpressure）

AMQP 1.0 採用**接收端主導的信用流控（Credit-Based Flow Control）**：

1. Receiver Link 建立後，消費端主動發送 `FLOW` Frame 告知 Broker「我目前能接收 `N` 筆訊息」（即 `link-credit = N`，對應 Spring 的 `spring.amqp.listener.initial-credits`）。
2. Broker 每送出 1 筆 `TRANSFER` Frame，剩餘 Credit 便減 1；當 Credit 歸零時，Broker **絕對不會再強推訊息**，徹底防止慢速消費端被流量打垮（OOM）。
3. 消費端消化完訊息後再補充新的 Credit。

> **實務調校**：若佇列需要高優先級（Priority `9`）訊息即時插隊，請勿將 `initial-credits` 設得過大，否則低優先級訊息會提前囤積在消費端記憶體中（詳見 [amqp-priority.md](./amqp-priority.md)）。

### 5.2 三種訊息傳遞語意

AMQP 1.0 透過發送端與接收端的結算時機（`settled` 旗標）原生支援三種傳遞保證：

| 傳遞語意 | 運作方式 | 特性與適用場景 |
| :--- | :--- | :--- |
| **At-Most-Once**（最多一次） | 發送端在送出前即標記 `settled=true`（Fire-and-Forget），不等待確認 | 延遲最低，但網路中斷可能遺失；適合遙測指標、可容忍遺失的日誌 |
| **At-Least-Once**（至少一次，**實務主流**） | 發送端等待接收端處理完成並回傳 `DISPOSITION` 後才結算 | **保證不遺失**，但斷線重投可能重複；**消費端須具備冪等性**（本專案採用） |
| **Exactly-Once**（剛好一次） | 雙方進行兩階段確認結算（2PC 概念） | 協定往返開銷大且多數雲端 Broker 支援有限；實務上普遍以 **At-Least-Once + 業務冪等** 取代 |

---

## 6. 訊息結算狀態（Disposition / Delivery Outcomes）

當消費端或 Broker 處理完一筆 `Delivery` 後，透過 `DISPOSITION` Frame 回覆標準的 **Outcome（結算結果）**：

| Outcome | AMQP 1.0 語意 | Broker 行為與本專案對應 |
| :--- | :--- | :--- |
| **`ACCEPTED`** | 已成功接收並處理完成 | Broker 正式刪除該筆訊息（本專案關閉 `auto-accept` 後，由 `AmqpResilienceConfiguration` 於業務成功後明確送出 `ACCEPT`） |
| **`REJECTED`** | 訊息無效、不可處理或重試耗盡（永久性錯誤） | **絕不重回原佇列**，直接觸發 Broker 原生死信路由（RabbitMQ 送往 `*.dlx` → `*.dlq`；Artemis 送往系統 `DLQ`） |
| **`RELEASED`** | 未處理退回原佇列，且**不增加** `delivery-count` | 供其他消費者重新領取；另在 RabbitMQ 4.x 中，發布至無任何 Queue 綁定的 `/exchanges/...` 廣播時，Broker 亦會回覆 `RELEASED`（本專案 `AmqpMessageProducer` 對此做非致命容錯） |
| **`MODIFIED`** | 處理失敗退回，可標記 `delivery-failed=true`（累加 `delivery-count`）或 `undeliverable-here=true` | 讓訊息有限次重投；當 `delivery-count` 達 Broker 上限（如 RabbitMQ `x-delivery-limit=5`、Artemis `maxDeliveryAttempts=5`）時自動轉入 DLQ |

---

## 7. AMQP 1.0 與其他常見通訊／訊息技術比較

| 技術 / 協議 | 核心定位 | 路由與過濾能力 | 典型適用場景 |
| :--- | :--- | :--- | :--- |
| **AMQP 1.0** | 企業級可靠訊息佇列與事件路由標準協議 | **強**（Point-to-Point、Pub/Sub、Topic Filter、Priority、原生 DLQ） | 微服務非同步指令、SAGA 交易協作、金融／電商可靠事件分派、多雲／跨 Broker 企業架構 |
| **Apache Kafka** | 分散式高吞吐事件串流日誌（Commit Log） | 弱（Partition 順序消費，無單筆 Priority / 原生逐筆 DLQ） | 大數據串流、日誌聚合、事件溯源（Event Sourcing）、需要歷史重播（Replay） |
| **MQTT** | 輕量級低頻寬 IoT 發布／訂閱協議 | 基礎（Topic Wildcard） | 物聯網裝置、行動端推播、高延遲／不穩定網路環境 |
| **HTTP / REST** | 同步請求／回應 API 協議 | 無（需自行整合負載平衡與重試） | 即時查詢、同步使用者互動、外部系統對外介面 |

---

## 8. AMQP 1.0 協議特性在本專案（`amqp-module`）的實作對照

| AMQP 1.0 規格概念 | 本專案對應實作與設定 | 檔案連結 |
| :--- | :--- | :--- |
| **Client 協議引擎** | Spring Boot 4.2 `spring-boot-starter-amqp`（`spring-amqp-client` + Apache Qpid ProtonJ2） | [pom.xml](../../pom.xml) |
| **Connection 心跳與自動重連 / TLS** | `ConnectionOptionsCustomizer` 設定 `idleTimeout`、指數退避重連與 `sslEnabled` | [AmqpResilienceConfiguration.java](../../src/main/java/com/example/amqp/config/config/AmqpResilienceConfiguration.java) |
| **Link Addressing（位址外部化）** | 依 Profile 切換 RabbitMQ（`/queues/`、`/exchanges/`）與 Artemis（無前綴、FQQN `<addr>::<q>`） | [application-rabbitmq.yml](../../src/main/resources/application-rabbitmq.yml)｜[application-artemis.yml](../../src/main/resources/application-artemis.yml) |
| **Header `priority`（0–9）與 `durable`** | `AmqpClient` Fluent API 寫入 `.priority(...)` 與 `.durable(...)`（補償／失敗事件提升至 `9`） | [AmqpMessageProducer.java](../../src/main/java/com/example/amqp/infrastructure/messaging/producer/AmqpMessageProducer.java)｜[amqp-priority.md](./amqp-priority.md) |
| **Application Properties 標頭路由** | `x-event-name`、`x-correlation-id`、`x-saga-id`、`x-target-id`（支援 Artemis SQL Filter 與 Scoped 分派） | [AmqpMessageHeaders.java](../../src/main/java/com/example/amqp/infrastructure/messaging/contract/constant/AmqpMessageHeaders.java) |
| **Link Credit 流控** | `spring.amqp.listener.initial-credits: 50`（視優先級插隊需求調整） | [application.yml](../../src/main/resources/application.yml) |
| **At-Least-Once 手動結算與 `REJECTED` 進 DLQ** | 關閉 `auto-accept: false`，由 `amqpConsumerRetryAdvice` 於成功送 `ACCEPT`、失敗／重試耗盡送 `REJECT`，並附 `POST /api/dlq-tests` 一鍵驗證 | [AmqpResilienceConfiguration.java](../../src/main/java/com/example/amqp/config/config/AmqpResilienceConfiguration.java)｜[test-04-retry-dlq-reconnect.md](../testing/test-04-retry-dlq-reconnect.md) |
| **發送端 `RELEASED` / `REJECTED` 確認追蹤** | `AmqpMessageProducer` 區分 Exchange 無訂閱者 `RELEASED`（容錯 `WARN`）與 `REJECTED`（快速失敗） | [AmqpMessageProducer.java](../../src/main/java/com/example/amqp/infrastructure/messaging/producer/AmqpMessageProducer.java) |
