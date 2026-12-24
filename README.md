# 通用 AMQP 1.0 微服務訊息模組（AMQP Module）

![Java](https://img.shields.io/badge/Java-17-orange)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.2.0-brightgreen)
![Protocol](https://img.shields.io/badge/Protocol-AMQP%201.0%20%2F%20ProtonJ2-blue)
![Brokers](https://img.shields.io/badge/Brokers-RabbitMQ%204.x%20%2F%20Artemis-red)
![Architecture](https://img.shields.io/badge/Architecture-DDD%20%2F%20Hexagonal-purple)
![API Docs](https://img.shields.io/badge/API%20Docs-SpringDoc%20OpenAPI%203-blue)
![Tests](https://img.shields.io/badge/Tests-32%20%2F%2032%20Passing-brightgreen)

`amqp-module` 是一個基於 **Spring Boot 4.2.0** 與 **通用 AMQP 1.0 協議（`spring-boot-starter-amqp` / `spring-amqp-client` / Apache Qpid ProtonJ2）** 建構的微服務訊息基礎模組，遵循 **DDD + Clean / Hexagonal Architecture（Ports & Adapters）**，旨在作為**研究 AMQP 1.0 協議行為**與**落地事件驅動架構（EDA）微服務**的參考基底。

本模組採無廠商綁定（Broker-Agnostic）設計，**免修改 Java 程式碼即可對接所有支援標準 AMQP 1.0 協議的訊息代理（MQ）**，包含開箱即用的 **RabbitMQ 4.x** 與 **Apache ActiveMQ Artemis**，並可透過外部組態延伸適配 **Azure Service Bus**、**ActiveMQ Classic**、**Solace PubSub+**、**Apache Qpid Broker-J** 等 AMQP 1.0 Broker。

為讓開發者能透過真實業務場景觀察 AMQP 1.0 的路由、優先級、確認機制、重試與死信行為，本專案內建了一組精簡且完整的 **「轉帳 SAGA 範例（`Transfer` + `Account`）」** 供參考與實測：

- **模組核心能力（基底保留）**：雙軌事件出站（`BaseEvent` / `DomainEvent`）、`AFTER_COMMIT` 防幽靈事件、非同步事件歷程記錄（`@Async` 單執行緒 FIFO）、Scoped 入站策略分派（`InboundEventDispatcher`）、消費端手動結算（`auto-accept: false` 明確 `ACCEPT`/`REJECT`）、消費／發送端退避重試（Spring 7 `RetryTemplate`）、原生 DLX/DLQ（附 `POST /api/dlq-tests` 一鍵實測端點）與 ProtonJ2 自動重連。
- **轉帳 SAGA 參考範例（示範用，可獨立抽離）**：涵蓋 **正向轉帳成功（扣款 → 入帳 → 完成）**、**轉入帳戶凍結觸發高優先級（Priority `9`）補償退款**、**轉出餘額不足快速失敗** 三條完整事件鏈路，搭配 Swagger UI、H2 `event_logs` 與本機 Broker 即時驗證。

---

## 支援與可適配的 AMQP 1.0 Broker

因本模組採用無廠商綁定（Broker-Agnostic）的 `spring-boot-starter-amqp`（Apache Qpid ProtonJ2），且已將連線、TLS（`app.amqp.ssl-enabled`）、監聽位址與領域事件路由全面外部化，僅需切換 [application.yml](src/main/resources/application.yml) 的 `spring.profiles.active`（或環境變數 `AMQP_BROKER`）即可跨 Broker 運作：

| Broker | 適配狀態 | 切換 Profile / 設定檔 | 本機建置 / 遷移指南 | 位址與路由特色 |
| :--- | :---: | :--- | :--- | :--- |
| **RabbitMQ 4.x** | **開箱即用** | `rabbitmq`<br>([application-rabbitmq.yml](src/main/resources/application-rabbitmq.yml)) | [docker-compose/rabbitmq/README.md](docker-compose/rabbitmq/README.md) | `/queues/<q>`、`/exchanges/<ex>/<rk>`；Quorum Queue + 原生 DLX/DLQ |
| **Apache ActiveMQ Artemis** | **開箱即用** | `artemis`<br>([application-artemis.yml](src/main/resources/application-artemis.yml)) | [docker-compose/artemis/README.md](docker-compose/artemis/README.md) | 無前綴 Queue、FQQN（`<addr>::<q>`）+ `"x-event-name"` SQL Filter；原生 `DLQ` 與完整 0–9 Priority |
| **Azure Service Bus** | **免改程式碼可適配** | 自訂 Profile + `app.amqp.ssl-enabled=true` | [multi-broker-migration-guide.md](doc/guide/multi-broker-migration-guide.md) | 強制 AMQPS `5671` + SAS Key；`<topic>/Subscriptions/<sub>` + SQL Filter；內建 `$deadletterqueue` |
| **其他標準 AMQP 1.0 Broker**<br>（ActiveMQ Classic、Solace PubSub+、Qpid Broker-J 等） | **免改程式碼可適配** | 新增 `application-<broker>.yml` | [multi-broker-migration-guide.md](doc/guide/multi-broker-migration-guide.md) | 依目標 Broker 覆寫位址語法（如 Classic 為 `queue://`、`topic://`）即可對接 |

---

## 本模組驗證的 AMQP 1.0 協議與架構特性

| 協議 / 架構面向 | 本模組實作與觀察重點 | 對應程式碼 / 文件 |
| :--- | :--- | :--- |
| **Broker-Agnostic 通用協議** | 不綁定 RabbitMQ 專屬 API（無 `RabbitTemplate` / `RabbitAdmin`），單一程式碼可對接 RabbitMQ 4.x、ActiveMQ Artemis、Azure Service Bus | [amqp-1.0-design.md](doc/design/amqp-1.0-design.md) |
| **AMQP 1.0 位址語意（Addressing）** | 區分點對點佇列 `/queues/<queue>` 與 Pub/Sub 交換機 `/exchanges/<exchange>/<routing-key>`，路由集中於外部組態 | [application.yml](src/main/resources/application.yml) |
| **傳輸確認（Settlement / Disposition）** | 發送端 `AmqpClient.send()` 追蹤 `ACCEPTED` / `RELEASED`（Exchange 無訂閱者廣播容錯） / `REJECTED`；消費端關閉 `auto-accept` 並於重試攔截器明確回覆 `ACCEPT` / `REJECT` | [AmqpMessageProducer.java](src/main/java/com/example/amqp/infrastructure/messaging/producer/AmqpMessageProducer.java)｜[AmqpResilienceConfiguration.java](src/main/java/com/example/amqp/config/config/AmqpResilienceConfiguration.java) |
| **訊息優先級（Header Priority `0–9`）** | 透過 AMQP 1.0 標準 `priority` 標頭，於轉帳 SAGA 中將失敗／補償事件提升至 `9`，並解析 RabbitMQ 4.x 與 Link Credit 交互行為 | [amqp-priority.md](doc/knowledge/amqp-priority.md) |
| **重試、原生 DLQ 與斷線重連** | 方案 A 應用層指數退避重試（永久性錯誤 0 重試直入原生 DLX/DLQ）、容器 `ErrorHandler` 保活、ProtonJ2 自動重連與 `POST /api/dlq-tests` 一鍵實測 | [amqp-retry-dlq-reconnect-design.md](doc/design/amqp-retry-dlq-reconnect-design.md)｜[DlqTestController.java](src/main/java/com/example/amqp/presentation/controller/DlqTestController.java) |
| **Application Properties 標頭路由** | 使用 `x-event-name`、`x-correlation-id`、`x-saga-id`、`x-target-id` 追蹤與分派事件，零污染領域模型 | [AmqpMessageHeaders.java](src/main/java/com/example/amqp/infrastructure/messaging/contract/constant/AmqpMessageHeaders.java) |
| **交易一致性與非同步事件稽核** | `AFTER_COMMIT` 防回滾幽靈事件，並透過單執行緒 FIFO 執行緒池 + `@Async` AOP 非同步寫入 `event_logs` 保序解耦 | [async-event-log-recording-design.md](doc/design/async-event-log-recording-design.md) |
| **分散式消費端冪等性** | 結合 `@Version` 樂觀鎖、領域冪等檢查與重試收斂，對照說明 DB 唯一約束 vs. 分散式鎖選型 | [distributed-consumer-idempotency.md](doc/architecture/distributed-consumer-idempotency.md) |

---

## 建議閱讀與體驗路徑

1. **掌握 AMQP 1.0 協議基礎與模組選型**：閱讀 [what-is-amqp-1.0.md](doc/knowledge/what-is-amqp-1.0.md)、[amqp-priority.md](doc/knowledge/amqp-priority.md) 與 [amqp-1.0-design.md](doc/design/amqp-1.0-design.md)。
2. **理解雙軌事件與入站／出站設計**：閱讀 [event-architecture-design.md](doc/design/event-architecture-design.md)、[eda-publish-consume-guide.md](doc/guide/eda-publish-consume-guide.md) 與 [amqp-orchestration-vs-choreography.md](doc/architecture/amqp-orchestration-vs-choreography.md)。
3. **透過轉帳 SAGA 範例實測**：依 [rabbitmq-saga-topology-setup.md](doc/testing/rabbitmq-saga-topology-setup.md)（RabbitMQ 4.x）或 [artemis-saga-topology-setup.md](doc/testing/artemis-saga-topology-setup.md)（ActiveMQ Artemis）準備拓撲，再依序跑通三份轉帳 SAGA 劇本（正向、凍結補償退款、餘額不足）。
4. **進階韌性與分散式保障**：透過 `POST /api/dlq-tests` 實測 [test-04-retry-dlq-reconnect.md](doc/testing/test-04-retry-dlq-reconnect.md)（0 重試進 DLQ、退避重試耗盡進 DLQ、ProtonJ2 重連），並延伸研讀 [distributed-consumer-idempotency.md](doc/architecture/distributed-consumer-idempotency.md) 與 [amqp-1.0-plan-b-design.md](doc/design/amqp-1.0-plan-b-design.md)。

---

## 完整文件索引（Documentation Index）

### 1. 協議知識與實戰開發指南
| 文件 | 主題說明 |
| :--- | :--- |
| [doc/knowledge/what-is-amqp-1.0.md](doc/knowledge/what-is-amqp-1.0.md) | **什麼是 AMQP 1.0 協議**：OASIS 標準定位、AMQP 1.0 vs. 0-9-1、四層多工模型、訊息結構、Link Credit、Disposition 結算與本專案實作對照 |
| [doc/knowledge/amqp-priority.md](doc/knowledge/amqp-priority.md) | **AMQP 1.0 Priority 機制深度解析**：標準 `0–9` 優先級、RabbitMQ 4.x 行為與 `initial-credits` 調校 |
| [doc/guide/eda-publish-consume-guide.md](doc/guide/eda-publish-consume-guide.md) | **EDA 實戰操作指南**：從 Publish（`BaseEvent` / `DomainEvent`）與 Consume（Scoped Dispatcher）切入的完整開發步驟 |
| [doc/guide/multi-broker-migration-guide.md](doc/guide/multi-broker-migration-guide.md) | **多 Broker 遷移指南**：將 RabbitMQ 4.x 替換為 ActiveMQ Artemis / Azure Service Bus 的設定、位址、TLS、Filter 與程式碼盤點 |

### 2. 架構決策（Architecture）
| 文件 | 主題說明 |
| :--- | :--- |
| [doc/architecture/amqp-orchestration-vs-choreography.md](doc/architecture/amqp-orchestration-vs-choreography.md) | **AMQP 1.0 編排 vs. 編舞選型**：以「是否依賴交換機路由拓撲」切入分析 Orchestration 與 Choreography |
| [doc/architecture/inbound-event-dispatching-architecture.md](doc/architecture/inbound-event-dispatching-architecture.md) | **入站事件分派架構**：Scoped `InboundEventDispatcher` 隔離邊界與編譯期型別安全設計 |
| [doc/architecture/distributed-consumer-idempotency.md](doc/architecture/distributed-consumer-idempotency.md) | **分散式消費端冪等性與分散式鎖指南**：多 Pod 併發去重、`@Version` / `UNIQUE` / Inbox Pattern 與何時才需分散式鎖 |

### 3. 核心設計文件（Design）
| 文件 | 主題說明 |
| :--- | :--- |
| [doc/design/amqp-1.0-design.md](doc/design/amqp-1.0-design.md) | **方案 B 選型與架構總覽**：Spring Boot 4.2 `spring-boot-starter-amqp` 自動配置、依賴與多 Broker 位址對照 |
| [doc/design/amqp-1.0-plan-b-design.md](doc/design/amqp-1.0-plan-b-design.md) | **方案 B 實作基線與生產強化藍圖**：已落地基線盤點，以及 TLS、重連、DLQ、冪等、可觀測性與 Testcontainers 規劃 |
| [doc/design/amqp-retry-dlq-reconnect-design.md](doc/design/amqp-retry-dlq-reconnect-design.md) | **重試（Retry）、死信（DLQ）與斷線重連設計**：Spring 7 `RetryTemplate`、`MODIFIED` + `x-delivery-limit`、雙層 DLQ 與 ProtonJ2 Reconnect |
| [doc/design/event-architecture-design.md](doc/design/event-architecture-design.md) | **雙軌事件架構設計**：`BaseEvent`（應用層主動發送）vs. `DomainEvent`（領域狀態變更事件）職責邊界與共軌發信機 |
| [doc/design/async-event-log-recording-design.md](doc/design/async-event-log-recording-design.md) | **`EventLog` 完整設計與非同步解耦**：`event_logs` Schema、充血 Entity、單執行緒 `@Async` AOP 寫入與 CQRS 查詢 API |
| [doc/design/inbound-event-dispatcher-design.md](doc/design/inbound-event-dispatcher-design.md) | **入站策略工廠詳細設計**：`InboundEventHandler` 與 `InboundEventDispatcher` 的類別協作與擴充方式 |
| [doc/design/saga-domain-event-example.md](doc/design/saga-domain-event-example.md) | **轉帳 SAGA 參考範例設計（`Transfer + Account`）**：雙聚合領域事件、路由表、事件日誌（`EventLog`）與狀態機 |

### 4. 轉帳 SAGA 流程拆解與端到端測試劇本（Flows & Testing）
| 測試 / 流程情境 | 流程設計文件 | 實測劇本（含 Request / Response / 事件時間軸） |
| :--- | :--- | :--- |
| **拓撲準備與總覽** | [saga-flows/README.md](doc/design/saga-flows/README.md) | [rabbitmq-saga-topology-setup.md](doc/testing/rabbitmq-saga-topology-setup.md)（RabbitMQ 4.x）｜[artemis-saga-topology-setup.md](doc/testing/artemis-saga-topology-setup.md)（ActiveMQ Artemis） |
| **情境 01：正向轉帳成功** | [01-transfer-happy-path.md](doc/design/saga-flows/01-transfer-happy-path.md) | [test-01-transfer-happy-path.md](doc/testing/test-01-transfer-happy-path.md)（5 筆事件，Priority 全 `4`） |
| **情境 02：帳戶凍結補償退款** | [02-transfer-compensation-refund.md](doc/design/saga-flows/02-transfer-compensation-refund.md) | [test-02-transfer-compensation-refund.md](doc/testing/test-02-transfer-compensation-refund.md)（7 筆事件，補償 Priority `9`） |
| **情境 03：餘額不足快速失敗** | [03-transfer-insufficient-balance.md](doc/design/saga-flows/03-transfer-insufficient-balance.md) | [test-03-transfer-insufficient-balance.md](doc/testing/test-03-transfer-insufficient-balance.md)（3 筆事件，免補償） |
| **情境 04：重試、原生 DLQ 與斷線重連** | [amqp-retry-dlq-reconnect-design.md](doc/design/amqp-retry-dlq-reconnect-design.md) | [test-04-retry-dlq-reconnect.md](doc/testing/test-04-retry-dlq-reconnect.md)（`POST /api/dlq-tests` 一鍵實測 0 重試／退避重試進 DLQ、ProtonJ2 重連） |

---

## 技術規格

| 項目 | 技術 / 套件 | 版本與說明 |
| :--- | :--- | :--- |
| **核心框架** | Spring Boot (`spring-boot-starter-parent`) | `4.2.0`（內含 Spring Framework 7 `RetryTemplate` 與 Jackson 3） |
| **程式語言** | Java | `17`（`maven.compiler.release=17`，相容 JDK 17–25 編譯） |
| **建置工具** | Apache Maven | `3.9.16`（內附 Maven Wrapper `mvnw` / `mvnw.cmd`） |
| **AMQP 1.0 訊息** | `spring-boot-starter-amqp` | `spring-amqp-client` + Apache Qpid ProtonJ2（自動裝配 `AmqpClient`、`@AmqpListener`、`JacksonJsonMessageConverter`） |
| **Web 與 API 文件** | `spring-boot-starter-webmvc`<br>`springdoc-openapi-starter-webmvc-ui` | OpenAPI 3 / Swagger UI（SpringDoc `3.3.0`） |
| **持久化與資料庫** | `spring-boot-starter-data-jpa` + H2 | H2 記憶體資料庫 + `spring-boot-h2console` |
| **開發輔助** | Lombok | 由父 POM 管理（僅供外層樣板精簡，`domain/` 層嚴格禁用） |

---

## 快速開始（Quick Start）

### 1. 離線編譯與測試（不需啟動 Broker）

```powershell
# Windows
.\mvnw.cmd clean test

# macOS / Linux
./mvnw clean test
```

### 2. 啟動本機 RabbitMQ 4.x（原生 AMQP 1.0）

- **方式 1（純淨空白啟動，自行練習透過 `rabbitmqadmin` 手動建立 Exchange / Queue / Binding）**：
  ```powershell
  docker compose -f docker-compose/rabbitmq/docker-compose.yml up -d
  ```
- **方式 2（疊加覆寫檔，自動載入完整 SAGA 與原生 DLX/DLQ 拓撲）**：
  ```powershell
  docker compose -f docker-compose/rabbitmq/docker-compose.yml -f docker-compose/rabbitmq/docker-compose.saga.yml up -d
  ```
  手動建置指令與驗證步驟請見 [doc/testing/rabbitmq-saga-topology-setup.md](doc/testing/rabbitmq-saga-topology-setup.md)。

### 3. 啟動應用程式與互動介面

```powershell
# 搭配 RabbitMQ 4.x
$env:AMQP_BROKER="rabbitmq"
.\mvnw.cmd spring-boot:run
```

| 介面 | 位址 | 備註 |
| :--- | :--- | :--- |
| **Swagger UI（OpenAPI 3）** | `http://localhost:8080/swagger-ui.html` | 體驗轉帳 SAGA 與 DLQ 測試 API（`/api/accounts`、`/api/transfers`、`/api/event-logs`、`/api/dlq-tests`） |
| **H2 Console** | `http://localhost:8080/h2-console` | JDBC URL：`jdbc:h2:mem:testdb`｜User：`sa`｜密碼留空 |
| **RabbitMQ Management UI** | `http://localhost:15672` | 帳密：`guest` / `guest`（Connections 確認 `AMQP 1.0`；DLQ 位於 `*.dlq`） |
| **ActiveMQ Artemis Console** | `http://localhost:8161/console` | 帳密：`artemis` / `artemis`（切換 `artemis` Profile 時檢視 Filter 與系統 `DLQ`） |

### 4. 切換其他 AMQP 1.0 Broker（內建 `rabbitmq` / `artemis` 雙 Profile）

無需修改任何 Java 程式碼，直接修改 [application.yml](src/main/resources/application.yml) 的 `spring.profiles.active`（`rabbitmq` ↔ `artemis`），或透過環境變數切換即可：

```powershell
# 1. 啟動本機 Apache ActiveMQ Artemis（若 RabbitMQ 正在佔用 5672 請先停止）
#    - 純淨空白啟動（手動建置拓撲）：
docker compose -f docker-compose/artemis/docker-compose.yml up -d
#    - 一鍵帶入完整 SAGA 拓撲（疊加覆寫檔）：
# docker compose -f docker-compose/artemis/docker-compose.yml -f docker-compose/artemis/docker-compose.saga.yml up -d

# 2. 切換至 artemis Profile（載入 application-artemis.yml）
$env:AMQP_BROKER="artemis"
.\mvnw.cmd spring-boot:run

# 若對接需加密之 AMQPS (5671) Broker，另行開啟 TLS 開關
$env:AMQP_SSL_ENABLED="true"
```

詳細多 Broker 差異與拓撲設定請見 [doc/guide/multi-broker-migration-guide.md](doc/guide/multi-broker-migration-guide.md)。

---

## 專案結構概覽

```text
amqp-module/
├── pom.xml
├── docker-compose/
│   ├── rabbitmq/
│   │   ├── README.md                        # RabbitMQ 4.x 建置與操作指南
│   │   ├── docker-compose.yml               # 純淨空白 RabbitMQ 4.x（Container: amqp-rabbitmq4.x，手動建置用）
│   │   ├── docker-compose.saga.yml          # SAGA 拓撲覆寫檔（搭配 -f 自動匯入 definitions.json）
│   │   └── definitions.json                 # 完整 SAGA 與原生 DLX/DLQ 拓撲（4 Exchanges / 6 Queues / 11 Bindings）
│   └── artemis/
│       ├── README.md                        # Apache ActiveMQ Artemis 建置與操作指南
│       ├── docker-compose.yml               # 純淨空白 Apache ActiveMQ Artemis（Container: amqp-artemis，手動建置用）
│       ├── docker-compose.saga.yml          # SAGA 拓撲覆寫檔（搭配 -f 自動掛載 broker.properties）
│       └── broker.properties                # 完整 SAGA、"x-event-name" Filter 與 DLQ 定義
├── doc/                                     # 完整協議知識、架構決策、設計文件與測試劇本（見上方索引）
└── src/
    ├── main/java/com/example/amqp/
    │   ├── config/                          # 全域配置層（config/*Configuration + properties/AmqpAppProperties）
    │   ├── domain/                          # 純 Java 領域層（shared/DomainEvent + 轉帳 SAGA 範例 account/、transfer/）
    │   ├── application/                     # 應用層（contract/、port/{in,out}/、service/、assembler/、exception/）
    │   ├── infrastructure/                  # 基礎設施層（messaging/{assembler,contract,producer,publisher,recorder}、persistence/、adapter/）
    │   └── presentation/                    # 表現層（controller/、advice/、listener/{shared,account,transfer,demo}/、resource/、assembler/）
    ├── main/resources/
    │   ├── application.yml                  # 共通設定與 Broker 切換開關（spring.profiles.active: rabbitmq / artemis）
    │   ├── application-rabbitmq.yml         # RabbitMQ 4.x 位址與 Topic Exchange 路由表
    │   └── application-artemis.yml          # Apache ActiveMQ Artemis 位址、FQQN 與 Multicast 路由表
    └── test/java/com/example/amqp/          # 8 支測試類別（共 32 個離線測試案例）
```

> **IDE 匯入提醒**：IntelliJ IDEA 開啟 `pom.xml`（Open as Project）並使用 JDK 17+；VS Code 安裝 *Extension Pack for Java* 開啟目錄即可自動載入。
