# Apache ActiveMQ Artemis（原生 AMQP 1.0）本機建置指南

本目錄提供 **Apache ActiveMQ Artemis（`apache/activemq-artemis:latest-alpine`）** Docker Compose 建置環境，原生完整支援 AMQP 1.0（含 0–9 級優先級與 Application Property SQL Filter），用於驗證 `amqp-module` 不改 Java 程式碼即可跨 Broker 切換的能力。

---

## 1. 目錄檔案說明

| 檔案 | 用途說明 |
| :--- | :--- |
| [docker-compose.yml](./docker-compose.yml) | **純淨空白 Artemis 服務定義**（Container 名稱 `amqp-artemis`），不掛載任何拓撲設定，啟動即乾淨空白供手動建置 |
| [docker-compose.saga.yml](./docker-compose.saga.yml) | **SAGA 拓撲覆寫檔**：搭配 `docker-compose.yml` 使用，啟動時自動掛載並載入 `broker.properties` |
| [broker.properties](./broker.properties) | **完整 SAGA 拓撲定義**：含 `demo.message.queue`（`ANYCAST`）、`transfer.topic::account.saga.queue`（3 類事件 `"x-event-name"` Filter）、`account.topic::transfer.saga.reply.queue`（5 類回覆 `"x-event-name"` Filter）與全域 `DLQ`（`maxDeliveryAttempts=5`） |

---

## 2. 預設連線資訊與環境變數

| 項目 | 預設值 | 環境變數 | 說明 |
| :--- | :--- | :--- | :--- |
| **AMQP 1.0 埠** | `5672` | `ARTEMIS_AMQP_PORT` | 應用程式 AMQP 1.0 連線埠（若同時跑 RabbitMQ，請改設如 `5673`） |
| **多協定埠** | `61616` | `ARTEMIS_CORE_PORT` | Core / AMQP / MQTT / STOMP 共用埠 |
| **Web Console** | `8161` | `ARTEMIS_CONSOLE_PORT` | 瀏覽器管理介面：`http://localhost:8161/console` |
| **管理員帳密** | `artemis` / `artemis` | `ARTEMIS_USER` / `ARTEMIS_PASSWORD` | 對應 `src/main/resources/application-artemis.yml` |

> **避免與 RabbitMQ 撞埠提醒**：若本機 `amqp-rabbitmq4.x` 正在佔用 `5672`，啟動 Artemis 前請先停止 RabbitMQ，或設定：
> ```powershell
> $env:ARTEMIS_AMQP_PORT = "5673"
> $env:AMQP_PORT = "5673"
> ```

---

## 3. 啟動建置方式（二選一）

### 方式 1：純淨空白啟動，再透過手動指令新增拓撲

直接執行 [docker-compose.yml](./docker-compose.yml) 即可啟動完全空白的 Artemis（**不掛載任何 `broker.properties`，無環境變數殘留風險**，僅保留系統 `DLQ` / `ExpiryQueue`），再自行透過 `artemis` CLI 手動建立拓撲。

> **重要提醒**：手動建置完成前**請先不要啟動 Spring Boot**，否則 Artemis 預設的 `auto-create-queues` 會先自動建立出沒有 Filter 的空白佇列。

#### 步驟 1-1：啟動純淨空白容器（PowerShell / CMD / bash 通用）

```powershell
docker compose -f docker-compose/artemis/docker-compose.yml down -v
docker compose -f docker-compose/artemis/docker-compose.yml up -d
```

#### 步驟 1-2：手動建立 Addresses、Queues 與 `"x-event-name"` SQL Filter

> 注意：`x-event-name` 含連字號 `-`，依 Artemis SQL-92 Filter 語法必須加上雙引號（`"x-event-name"`），否則會報錯 `AMQ224006: Invalid filter`。

**Windows PowerShell：**
```powershell
# 1. 建立點對點預設測試佇列（ANYCAST）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create `
  --user artemis --password artemis `
  --name demo.message.queue --address demo.message.queue `
  --anycast --durable --preserve-on-no-consumers --auto-create-address --silent

# 2. 建立 Account SAGA 訂閱佇列（MULTICAST + 3 類 Transfer 事件 Filter）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create `
  --user artemis --password artemis `
  --name account.saga.queue --address transfer.topic `
  --multicast --durable --preserve-on-no-consumers --auto-create-address --silent `
  --filter "\`"x-event-name\`" IN ('TransferRequestedEvent','TransferDebitedEvent','TransferCompensationStartedEvent')"

# 3. 建立 Transfer SAGA 回覆訂閱佇列（MULTICAST + 5 類 Account 回覆 Filter，排除 AccountCreatedEvent）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create `
  --user artemis --password artemis `
  --name transfer.saga.reply.queue --address account.topic `
  --multicast --durable --preserve-on-no-consumers --auto-create-address --silent `
  --filter "\`"x-event-name\`" IN ('AccountDebitedEvent','AccountDebitFailedEvent','AccountCreditedEvent','AccountCreditFailedEvent','AccountRefundedEvent')"
```

**Windows CMD（命令提示字元）或 Linux / macOS bash：**
```cmd
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create --user artemis --password artemis --name demo.message.queue --address demo.message.queue --anycast --durable --preserve-on-no-consumers --auto-create-address --silent
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create --user artemis --password artemis --name account.saga.queue --address transfer.topic --multicast --durable --preserve-on-no-consumers --auto-create-address --silent --filter "\"x-event-name\" IN ('TransferRequestedEvent','TransferDebitedEvent','TransferCompensationStartedEvent')"
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create --user artemis --password artemis --name transfer.saga.reply.queue --address account.topic --multicast --durable --preserve-on-no-consumers --auto-create-address --silent --filter "\"x-event-name\" IN ('AccountDebitedEvent','AccountDebitFailedEvent','AccountCreditedEvent','AccountCreditFailedEvent','AccountRefundedEvent')"
```

---

### 方式 2：執行 `docker compose up -d` 時自動帶入完整拓撲配置

加上覆寫檔 [docker-compose.saga.yml](./docker-compose.saga.yml)，容器啟動時會自動掛載 [broker.properties](./broker.properties) 並一次建好全部 SAGA Addresses、Queues、`"x-event-name"` SQL Filter 與全域 `DLQ`（`maxDeliveryAttempts=5`），無需任何手動 CLI 操作（PowerShell / CMD / bash 通用）：

```powershell
docker compose -f docker-compose/artemis/docker-compose.yml -f docker-compose/artemis/docker-compose.saga.yml down -v
docker compose -f docker-compose/artemis/docker-compose.yml -f docker-compose/artemis/docker-compose.saga.yml up -d
```

---

## 4. 驗證建置與切換應用程式啟動

```powershell
# 1. 確認容器健康與所有 Address / Queue / Filter 皆已生效
docker ps --filter "name=amqp-artemis"
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue stat --user artemis --password artemis
# 確認 JSON 中 account.saga.queue 與 transfer.saga.reply.queue 的 "filter" 欄位皆非空
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue stat --user artemis --password artemis --json

# 2. 切換 amqp-module 為 artemis Profile 並啟動（免改 Java 程式碼）
$env:AMQP_BROKER = "artemis"
.\mvnw.cmd spring-boot:run
```

> 亦可直接將 [src/main/resources/application.yml](../../src/main/resources/application.yml) 的 `spring.profiles.active` 改為 `${AMQP_BROKER:artemis}`，並參考 [src/main/resources/application-artemis.yml](../../src/main/resources/application-artemis.yml)。

---

## 5. 進入 Artemis Web Management Console（UI 介面）

容器啟動且狀態顯示 `healthy` 後，即可透過瀏覽器進入內建的 **Artemis Web Console（Hawtio）** 檢視拓撲、Filter、消費者連線與訊息內容：

| 項目 | 登入資訊 |
| :--- | :--- |
| **UI 網址** | `http://localhost:8161/console`（若改設 `ARTEMIS_CONSOLE_PORT` 請替換埠號） |
| **帳號（Username）** | `artemis`（對應環境變數 `ARTEMIS_USER`） |
| **密碼（Password）** | `artemis`（對應環境變數 `ARTEMIS_PASSWORD`） |

> 本目錄的 [docker-compose.yml](./docker-compose.yml) 已預先加入 `EXTRA_ARGS: --http-host 0.0.0.0 --relax-jolokia`，讓嵌入式 Jetty 綁定 `0.0.0.0:8161` 並允許從本機瀏覽器直接登入操作 Console，無需額外修改 `bootstrap.xml` 或 `jolokia-access.xml`。

### 登入後常用檢視位置

1. **檢查 Addresses 與 Queues（左側 `Artemis` 樹狀選單或頂部 `Addresses` / `Queues` 分頁）**：
   - 確認 `demo.message.queue`（`ANYCAST`）、`transfer.topic::account.saga.queue`（`MULTICAST`）與 `account.topic::transfer.saga.reply.queue`（`MULTICAST`）皆已建立。
   - 於 **Queues** 列表中檢查 `Filter` 欄位是否顯示 `"x-event-name" IN (...)`（不可為空），且啟動 Spring Boot 後兩條 SAGA 佇列的 `Consumer Count` 皆為 `1`。
2. **確認 AMQP 1.0 連線（`Connections` 分頁）**：
   - 啟動 Spring Boot 後，可看到 `Protocol = AMQP` 的活躍連線。
3. **檢視訊息、優先級與死信（`Browse` / `DLQ`）**：
   - 點選任一 Queue（包含系統 **`DLQ`**）→ **Browse Queue**，可直接查看訊息 Body、AMQP `Priority`（`0–9`）與 `x-event-name` 等 Application Properties。
   - 點選指定 Address 或 Queue → **Send Message**，可手動送出測試訊息驗證 [test-04-retry-dlq-reconnect.md](../../doc/testing/test-04-retry-dlq-reconnect.md)。

> 確認完成後，即可依 [doc/testing/](../../doc/testing/) 執行轉帳 API 進行端到端 SAGA 驗證。

---

## 6. 常用維運與停止指令

```powershell
# 清空佇列殘留訊息（含系統 DLQ）
foreach ($q in @("demo.message.queue", "account.saga.queue", "transfer.saga.reply.queue", "DLQ")) {
    docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue purge --user artemis --password artemis --name $q --silent
}

# 停止容器（保留狀態）
docker compose -f docker-compose/artemis/docker-compose.yml down

# 停止並徹底清除資料卷（重建乾淨環境）
docker compose -f docker-compose/artemis/docker-compose.yml down -v
```

> **延伸閱讀**：完整手動建置與測試前驗證步驟請見 [artemis-saga-topology-setup.md](../../doc/testing/artemis-saga-topology-setup.md)；多 Broker 位址語法、SQL Filter 與 Azure Service Bus 對照請見 [multi-broker-migration-guide.md](../../doc/guide/multi-broker-migration-guide.md)。
