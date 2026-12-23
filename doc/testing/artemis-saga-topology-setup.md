# 測試前準備：Apache ActiveMQ Artemis 手動 Docker 指令建立轉帳 SAGA 拓撲指南

> **適用對象**：準備於 **Apache ActiveMQ Artemis（原生 AMQP 1.0）** 環境進行精簡轉帳 SAGA（`Transfer` + `Account`）端到端測試與原生 DLQ 驗證之開發與測試人員  
> **目標容器**：`amqp-artemis`（`apache/activemq-artemis:latest-alpine`，內建 `/var/lib/artemis-instance/bin/artemis` CLI）  
> **完整拓撲規模**：**3 個業務 Addresses（1 `ANYCAST` + 2 `MULTICAST`）、3 個持久業務 Queues（含 2 組 `x-event-name` SQL Filter）、1 個全域系統 `DLQ`（`maxDeliveryAttempts=5`）**  
> **搭配閱讀**：[saga-domain-event-example.md](../design/saga-domain-event-example.md)｜[multi-broker-migration-guide.md](../guide/multi-broker-migration-guide.md)｜[amqp-retry-dlq-reconnect-design.md](../design/amqp-retry-dlq-reconnect-design.md)｜[各 SAGA 流程拆解與拓撲對照總覽](../design/saga-flows/README.md)｜[docker-compose.yml](../../docker-compose/artemis/docker-compose.yml)

---

## 0. 與 RabbitMQ 拓撲模型快速對照

| 概念 | RabbitMQ 4.x（[rabbitmq-saga-topology-setup.md](./rabbitmq-saga-topology-setup.md)） | Apache ActiveMQ Artemis（本文件） |
| :--- | :--- | :--- |
| **點對點佇列** | `/queues/demo.message.queue`（Quorum Queue） | `demo.message.queue`（`ANYCAST` Address + 同名 Queue） |
| **Pub/Sub 路由** | Topic Exchange + Routing Key Binding | `MULTICAST` Address + Subscription Queue + **`x-event-name` SQL Filter** |
| **消費端監聽位址** | `/queues/account.saga.queue` | FQQN：`transfer.topic::account.saga.queue`（於 [application-artemis.yml](../../src/main/resources/application-artemis.yml) 設定） |
| **死信與重投上限** | 2 個 DLX + 3 個 DLQ + 3 條 Binding + `x-delivery-limit=5` | 全域 `addressSettings."#"` 統一指向系統 `DLQ` + `maxDeliveryAttempts=5` |
| **Priority `0–9`** | RabbitMQ 4.x 依佇列類型受限 | **原生完整支援 AMQP 1.0 `0–9` 優先級排序** |

---

## 1. 啟動容器（二選一：純淨空白手動建置 vs. 覆寫檔自動帶入完整拓撲）

本專案採用雙檔分離設計，完全不會有環境變數殘留誤載入的問題：

> [!IMPORTANT]
> 1. **避免與 RabbitMQ 撞埠**：RabbitMQ（`amqp-rabbitmq4.x`）與 Artemis 預設皆使用 AMQP 1.0 埠 `5672`。啟動前請先停止 RabbitMQ，或另設 `$env:ARTEMIS_AMQP_PORT = "5673"` 與 `$env:AMQP_PORT = "5673"`。
> 2. **重建乾淨狀態**：若先前已建立過不同 Filter 或舊資料，請先執行 `down -v` 清除舊狀態後再啟動。

### 方式 1：純淨空白啟動，再手動建置拓撲（PowerShell / CMD / bash 通用）
直接啟動 [docker-compose.yml](../../docker-compose/artemis/docker-compose.yml)，**不掛載任何 `broker.properties`**，僅保留系統預設 `DLQ` / `ExpiryQueue`，接著執行 [第 2 節](#2-手動執行-docker-指令建立完整拓撲)：

```powershell
docker compose -f docker-compose/artemis/docker-compose.yml down -v
docker compose -f docker-compose/artemis/docker-compose.yml up -d
```

### 方式 2：`docker compose up -d` 搭配覆寫檔自動帶入完整拓撲（一鍵建置）
疊加 [docker-compose.saga.yml](../../docker-compose/artemis/docker-compose.saga.yml)，啟動時自動掛載 [broker.properties](../../docker-compose/artemis/broker.properties)，一次建好全部業務 Addresses、Queues、`"x-event-name"` SQL Filter 與全域 `DLQ`（`maxDeliveryAttempts=5`），完成後可直接跳至 [第 3 節](#3-測試前驗證清單pre-test-verification)：

```powershell
docker compose -f docker-compose/artemis/docker-compose.yml -f docker-compose/artemis/docker-compose.saga.yml down -v
docker compose -f docker-compose/artemis/docker-compose.yml -f docker-compose/artemis/docker-compose.saga.yml up -d
```

確認容器健康、Web Console 就緒（`http://localhost:8161/console`，帳密 `artemis` / `artemis`）且內建 `artemis` CLI 可用：

```powershell
docker ps --filter "name=amqp-artemis"
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis version
```

> **獨立容器 UI 連線提醒**：本專案的 [docker-compose.yml](../../docker-compose/artemis/docker-compose.yml) 已預先設定 `EXTRA_ARGS: --http-host 0.0.0.0 --relax-jolokia`。若您使用自行另建的獨立 Artemis 容器且瀏覽器連不上 `http://localhost:8161/console`，請確認 `EXTRA_ARGS` 包含 `--http-host 0.0.0.0`（不可只寫 `--relax-jolokia`）。

---

## 2. 手動執行 Docker 指令建立完整拓撲

> [!NOTE]
> - Artemis 的 `artemis` CLI 位於容器內的 `/var/lib/artemis-instance/bin/artemis`，管理操作需帶入 `--user artemis --password artemis`。
> - 加上 `--silent`（以及明確指定 `--no-multicast` / `--no-anycast` / `--auto-create-address`）可避免在非互動式 `docker exec`（CMD 或 PowerShell）中觸發互動詢問導致卡住或報錯。
> - 加上 `--preserve-on-no-consumers` 可確保無消費者連線時，訂閱佇列不會被自動清除（維持持久訂閱語意）。
> - 若您的容器名稱並非 `amqp-artemis`，請先以 `docker ps` 確認名稱並替換指令中的 `amqp-artemis`。

### 步驟 1：建立 3 個 Addresses（1 個 `ANYCAST` + 2 個 `MULTICAST`）

```powershell
# 預設 BaseEvent 點對點位址（ANYCAST，對應 application-artemis.yml 的 app.amqp.destination）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis address create --user artemis --password artemis --name demo.message.queue --anycast --no-multicast --silent

# 業務領域事件 Pub/Sub 位址（MULTICAST，對應 domain-events.routes）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis address create --user artemis --password artemis --name transfer.topic --multicast --no-anycast --silent
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis address create --user artemis --password artemis --name account.topic --multicast --no-anycast --silent
```

### 步驟 2：建立 3 個持久 Queues 與 2 組 `"x-event-name"` SQL Filter

> [!CAUTION]
> **兩項關鍵 Filter 規範（務必遵守）**：
> 1. **含連字號標頭 `x-event-name` 必須加上雙引號（`"x-event-name"`）**：Artemis Filter 採用 SQL-92 / JMS Selector 語法，未加雙引號的 `-` 會被視為減號運算子，導致 `AMQ224006: Invalid filter` 建佇列失敗；若隨後啟動 Spring Boot，Artemis 會自動建立無 Filter 的空白佇列。
> 2. **`transfer.saga.reply.queue` 切勿省略 `--filter` 或納入 `AccountCreatedEvent`**：建立帳戶（`POST /api/accounts`）會發布 `AccountCreatedEvent` 至 `account.topic`，該事件不屬於轉帳 SAGA 回覆；若未過濾掉，會導致 `TransferSagaReplyAmqpListener` 拒收。請精準只篩選以下 5 類 `Account*` 回覆事件。

#### Windows CMD（命令提示字元）或 Linux / macOS bash

```cmd
REM 2-1. 預設 BaseEvent 點對點佇列（ANYCAST，無需 Filter）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create --user artemis --password artemis --name demo.message.queue --address demo.message.queue --anycast --durable --preserve-on-no-consumers --auto-create-address --silent

REM 2-2. AccountSagaAmqpListener 訂閱佇列（處理扣款、入帳、補償退款 3 類 Transfer 事件）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create --user artemis --password artemis --name account.saga.queue --address transfer.topic --multicast --durable --preserve-on-no-consumers --auto-create-address --silent --filter "\"x-event-name\" IN ('TransferRequestedEvent','TransferDebitedEvent','TransferCompensationStartedEvent')"

REM 2-3. TransferSagaReplyAmqpListener 訂閱佇列（接收帳戶回覆並推進 Transfer 狀態機，精準 5 類不含 AccountCreatedEvent）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create --user artemis --password artemis --name transfer.saga.reply.queue --address account.topic --multicast --durable --preserve-on-no-consumers --auto-create-address --silent --filter "\"x-event-name\" IN ('AccountDebitedEvent','AccountDebitFailedEvent','AccountCreditedEvent','AccountCreditFailedEvent','AccountRefundedEvent')"
```

#### Windows PowerShell

```powershell
# 2-1. 預設 BaseEvent 點對點佇列（ANYCAST，無需 Filter）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create --user artemis --password artemis --name demo.message.queue --address demo.message.queue --anycast --durable --preserve-on-no-consumers --auto-create-address --silent

# 2-2. AccountSagaAmqpListener 訂閱佇列（PowerShell 需以 \`" 傳遞雙引號給容器內 Artemis CLI）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create --user artemis --password artemis --name account.saga.queue --address transfer.topic --multicast --durable --preserve-on-no-consumers --auto-create-address --silent --filter "\`"x-event-name\`" IN ('TransferRequestedEvent','TransferDebitedEvent','TransferCompensationStartedEvent')"

# 2-3. TransferSagaReplyAmqpListener 訂閱佇列（精準 5 類，不含 AccountCreatedEvent）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create --user artemis --password artemis --name transfer.saga.reply.queue --address account.topic --multicast --durable --preserve-on-no-consumers --auto-create-address --silent --filter "\`"x-event-name\`" IN ('AccountDebitedEvent','AccountDebitFailedEvent','AccountCreditedEvent','AccountCreditFailedEvent','AccountRefundedEvent')"
```

> [!WARNING]
> **切勿在未建立拓撲前先啟動 Spring Boot！**  
> Artemis 預設啟用 `auto-create-queues`，若 Spring Boot 先連線會自動建立無 Filter（`"filter": ""`）的佇列；且 Artemis 的 `queue update` **不會更新既有佇列的 `filter`**。若發現佇列已存在且 `"filter": ""`，請先刪除後再重新建立：
> ```cmd
> docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue delete --user artemis --password artemis --name account.saga.queue --removeConsumers --silent
> docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue delete --user artemis --password artemis --name transfer.saga.reply.queue --removeConsumers --silent
> ```
> 刪除後再重新執行上方 `queue create` 指令（若 Spring Boot 正在運行，建議先停掉應用程式，建完並確認 `queue stat --json` 的 `"filter"` 非空後再啟動）。

### 步驟 3：確認全域死信佇列（`DLQ`）與重投上限

與 RabbitMQ 需逐一宣告 DLX / DLQ 與 Binding 不同，Apache ActiveMQ Artemis 實例預設已內建系統級 `DLQ` 與 `ExpiryQueue`：
- **方式 1（[docker-compose.yml](../../docker-compose/artemis/docker-compose.yml) 純淨空白啟動）**：Artemis 內建預設會將死信送往系統 `DLQ`，預設 `max-delivery-attempts` 為 `10`。
- **方式 2（[docker-compose.saga.yml](../../docker-compose/artemis/docker-compose.saga.yml) 載入 [broker.properties](../../docker-compose/artemis/broker.properties)）**：已額外設定全域上限與 RabbitMQ 的 `x-delivery-limit=5` 對齊：
  ```properties
  addressSettings."#".deadLetterAddress=DLQ
  addressSettings."#".expiryAddress=ExpiryQueue
  addressSettings."#".maxDeliveryAttempts=5
  ```

---

## 3. 測試前驗證清單（Pre-Test Verification）

啟動 Spring Boot 前，核對所有 Address、Queue 與 Filter 狀態：

```powershell
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis address show --user artemis --password artemis
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue stat --user artemis --password artemis
# 進階確認 JSON 內兩個 SAGA 佇列的 "autoCreated" 為 "false" 且 "filter" 非空（"\"x-event-name\" IN (...)"）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue stat --user artemis --password artemis --json
```

### 預期拓撲與 FQQN 訂閱核對表

| Address | Routing Type | Queue Name | `@AmqpListener` 監聽位址（FQQN） | `"x-event-name"` Filter |
| :--- | :--- | :--- | :--- | :--- |
| `demo.message.queue` | `ANYCAST` | `demo.message.queue` | `demo.message.queue` | *(無，點對點直投)* |
| `transfer.topic` | `MULTICAST` | `account.saga.queue` | `transfer.topic::account.saga.queue` | `"x-event-name" IN ('TransferRequestedEvent','TransferDebitedEvent','TransferCompensationStartedEvent')` |
| `account.topic` | `MULTICAST` | `transfer.saga.reply.queue` | `account.topic::transfer.saga.reply.queue` | `"x-event-name" IN ('AccountDebitedEvent','AccountDebitFailedEvent','AccountCreditedEvent','AccountCreditFailedEvent','AccountRefundedEvent')` |
| `DLQ` | `ANYCAST` | `DLQ` | *(系統死信佇列)* | *(無，承接所有 `REJECTED` 或超次訊息)* |

> 亦可開啟 Artemis Web Console（`http://localhost:8161/console`，帳密 `artemis` / `artemis`），於左側樹狀選單確認上述 Addresses 與 Queues 的 `Filter` 屬性是否正確掛載。

---

## 4. 切換 `artemis` Profile 啟動與重測前清空佇列

### 啟動 Spring Boot（免改 Java 程式碼）

**Windows PowerShell：**
```powershell
$env:AMQP_BROKER = "artemis"
# 若為避免與 RabbitMQ 撞埠改用 5673，請取消下行註解：
# $env:AMQP_PORT = "5673"
.\mvnw.cmd spring-boot:run
```

**Windows CMD（命令提示字元）：**
```cmd
set AMQP_BROKER=artemis
mvnw.cmd spring-boot:run
```

> 若已在 [application.yml](../../src/main/resources/application.yml) 將 `spring.profiles.active` 預設改為 `artemis`，直接執行 `.\mvnw.cmd spring-boot:run` 即可。

啟動完成後，執行 `artemis queue stat` 或開啟 Web Console（`http://localhost:8161/console`，帳密 `artemis` / `artemis`）確認 `account.saga.queue` 與 `transfer.saga.reply.queue` 的 `CONSUMER_COUNT` 皆為 `1`。

### 重測前清空佇列殘留訊息（選用）

```powershell
foreach ($q in @(
    "demo.message.queue",
    "account.saga.queue",
    "transfer.saga.reply.queue",
    "DLQ"
)) {
    docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue purge --user artemis --password artemis --name $q --silent
}
```

---

## 5. 測試後驗證：檢視 `event_logs` 事件歷程、Priority 與 DLQ 行為

啟動 Spring Boot 並依 [saga-domain-event-example.md](../design/saga-domain-event-example.md) 執行轉帳測試後，可透過以下方式驗證：

1. **Swagger UI**（`http://localhost:8080/swagger-ui.html`）：
   - `GET /api/event-logs`：檢視全系統所有領域事件歷程。
   - `GET /api/event-logs/correlation/{correlationId}`：代入該筆轉帳回傳的 `sagaId`，檢視單筆轉帳從發起、扣款、入帳／補償退款到結束的完整時間軸與優先級（正向 5 筆、凍結補償 7 筆、餘額不足 3 筆）。
2. **H2 Console**（`http://localhost:8080/h2-console`，JDBC URL：`jdbc:h2:mem:testdb`，User：`sa`，密碼留空）：
   ```sql
   SELECT ID, CORRELATION_ID, EVENT_NAME, PRIORITY, DESTINATION, OCCURRED_AT
   FROM EVENT_LOGS
   ORDER BY ID;
   ```
3. **驗證原生 DLQ（選用）**：
   - 於 Artemis Web Console（`http://localhost:8161/console`）點選 `transfer.topic` → **Send Message**：
     - **Headers**：新增 `x-event-name` = `TransferRequestedEvent`（需通過 Queue Filter 才會投遞至 `account.saga.queue`）
     - **Body**：填入無法反序列化或缺少必要欄位的無效 JSON（例如 `{"invalid": true}`）
   - 觀察應用日誌：消費端拋出反序列化／參數例外 → 方案 A 判定為不可重試異常，**0 次重試立即回傳 AMQP 1.0 `REJECTED`** → 訊息自動落入系統 `DLQ`，`account.saga.queue` 不阻塞。
   - （備註：若往 `transfer.topic` 發送 `x-event-name: UnknownEvent`，Artemis 會在 Broker 端直接依 SQL Filter 過濾丟棄而不會進入 `account.saga.queue`，此為正常 Filter 行為。）
4. **驗證 AMQP 1.0 Priority `0–9`（選用）**：
   - 執行 [test-02-transfer-compensation-refund.md](./test-02-transfer-compensation-refund.md) 時，可在應用暫停消費的狀態下透過 Artemis Web Console **Browse Queue** 觀察補償事件（`TransferCompensationStartedEvent`、`AccountCreditFailedEvent`）的 AMQP `Priority = 9`，驗證 Artemis 原生優先級傳遞。

---

## 6. 對應 API 端到端測試案例清單

拓撲準備與驗證完成後，以下四份 API 端到端測試劇本與 RabbitMQ 完全共用（無需修改請求格式）：

1. [test-01-transfer-happy-path.md](./test-01-transfer-happy-path.md) — 正向轉帳成功（5 筆 `event_logs`）
2. [test-02-transfer-compensation-refund.md](./test-02-transfer-compensation-refund.md) — 轉入帳戶凍結 → 高優先級補償退款（7 筆 `event_logs`，含 Priority `9`）
3. [test-03-transfer-insufficient-balance.md](./test-03-transfer-insufficient-balance.md) — 轉出餘額不足快速失敗（3 筆 `event_logs` + `400`/`404` 邊界驗證）
4. [test-04-retry-dlq-reconnect.md](./test-04-retry-dlq-reconnect.md) — Retry、原生 DLQ 與 ProtonJ2 斷線重連驗證
