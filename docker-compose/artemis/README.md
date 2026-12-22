# Apache ActiveMQ Artemis（原生 AMQP 1.0）本機建置指南

本目錄提供 **Apache ActiveMQ Artemis（`apache/activemq-artemis:latest-alpine`）** Docker Compose 建置環境，原生完整支援 AMQP 1.0（含 0–9 級優先級與 Application Property SQL Filter），用於驗證 `amqp-module` 不改 Java 程式碼即可跨 Broker 切換的能力。

---

## 1. 目錄檔案說明

| 檔案 | 用途說明 |
| :--- | :--- |
| [docker-compose.yml](./docker-compose.yml) | Artemis 服務定義（Container 名稱 `amqp-artemis`），透過 `configs` 掛載外部屬性定義檔並以 `--properties` 顯式載入 |
| [broker.properties](./broker.properties) | **預設完整拓撲**：含 `demo.message.queue`（`ANYCAST`）、`transfer.topic::account.saga.queue`（3 類事件 `x-event-name` Filter）、`account.topic::transfer.saga.reply.queue`（5 類回覆 `x-event-name` Filter）與全域 `DLQ`（`maxDeliveryAttempts=5`） |
| [broker.minimal.properties](./broker.minimal.properties) | **純淨空白定義**：不預建任何業務 Address 與 Queue，僅保留系統預設 `DLQ` / `ExpiryQueue`，供手動練習建置 |

---

## 2. 預設連線資訊與環境變數

| 項目 | 預設值 | 環境變數 | 說明 |
| :--- | :--- | :--- | :--- |
| **AMQP 1.0 埠** | `5672` | `ARTEMIS_AMQP_PORT` | 應用程式 AMQP 1.0 連線埠（若同時跑 RabbitMQ，請改設如 `5673`） |
| **多協定埠** | `61616` | `ARTEMIS_CORE_PORT` | Core / AMQP / MQTT / STOMP 共用埠 |
| **Web Console** | `8161` | `ARTEMIS_CONSOLE_PORT` | 瀏覽器管理介面：`http://localhost:8161/console` |
| **管理員帳密** | `artemis` / `artemis` | `ARTEMIS_USER` / `ARTEMIS_PASSWORD` | 對應 `src/main/resources/application-artemis.yml` |
| **拓撲屬性檔** | `./broker.properties` | `ARTEMIS_PROPERTIES_FILE` | 可切換為 `./broker.minimal.properties` |

> **避免與 RabbitMQ 撞埠提醒**：若本機 `amqp-rabbitmq4.x` 正在佔用 `5672`，啟動 Artemis 前請先停止 RabbitMQ，或設定：
> ```powershell
> $env:ARTEMIS_AMQP_PORT = "5673"
> $env:AMQP_PORT = "5673"
> ```

---

## 3. 啟動建置方式（二選一）

### 方式 A：一鍵自動載入完整 SAGA + Filter + DLQ 拓撲（推薦快速體驗）

```powershell
# 清除先前可能設過的覆寫環境變數，使用預設 ./broker.properties
Remove-Item Env:ARTEMIS_PROPERTIES_FILE -ErrorAction SilentlyContinue
docker compose -f docker-compose/artemis/docker-compose.yml down -v
docker compose -f docker-compose/artemis/docker-compose.yml up -d
```

### 方式 B：純淨空白啟動 + 手動建立拓撲（適合練習 `artemis` CLI）

```powershell
# 1. 以空白屬性檔啟動容器
$env:ARTEMIS_PROPERTIES_FILE = "./broker.minimal.properties"
docker compose -f docker-compose/artemis/docker-compose.yml down -v
docker compose -f docker-compose/artemis/docker-compose.yml up -d

# 2. 建立點對點預設測試佇列（ANYCAST）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create `
  --user artemis --password artemis `
  --name demo.message.queue --address demo.message.queue `
  --anycast --durable --preserve-on-no-consumers

# 3. 建立 Account SAGA 訂閱佇列（MULTICAST + 3 類 Transfer 事件 Filter）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create `
  --user artemis --password artemis `
  --name account.saga.queue --address transfer.topic `
  --multicast --durable --preserve-on-no-consumers `
  --filter "x-event-name IN ('TransferRequestedEvent','TransferDebitedEvent','TransferCompensationStartedEvent')"

# 4. 建立 Transfer SAGA 回覆訂閱佇列（MULTICAST + 5 類 Account 回覆 Filter，排除 AccountCreatedEvent）
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue create `
  --user artemis --password artemis `
  --name transfer.saga.reply.queue --address account.topic `
  --multicast --durable --preserve-on-no-consumers `
  --filter "x-event-name IN ('AccountDebitedEvent','AccountDebitFailedEvent','AccountCreditedEvent','AccountCreditFailedEvent','AccountRefundedEvent')"
```

---

## 4. 驗證建置與切換應用程式啟動

```powershell
# 1. 確認容器健康與所有 Address / Queue / Filter 皆已生效
docker ps --filter "name=amqp-artemis"
docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue stat --user artemis --password artemis

# 2. 切換 amqp-module 為 artemis Profile 並啟動（免改 Java 程式碼）
$env:AMQP_BROKER = "artemis"
.\mvnw.cmd spring-boot:run
```

> 亦可直接將 [src/main/resources/application.yml](../../src/main/resources/application.yml) 的 `spring.profiles.active` 改為 `${AMQP_BROKER:artemis}`，並參考 [src/main/resources/application-artemis.yml](../../src/main/resources/application-artemis.yml)。

啟動後可開啟 Artemis Web Console（`http://localhost:8161/console`，`artemis` / `artemis`）：
- 於 **Queues** 確認 `transfer.topic::account.saga.queue` 與 `account.topic::transfer.saga.reply.queue` 皆顯示 `Consumer Count = 1`，且各自掛載對應的 `x-event-name` Filter。
- 直接依 [doc/testing/](../../doc/testing/) 執行轉帳 API 即可完成端到端 SAGA 驗證。

---

## 5. 常用維運與停止指令

```powershell
# 清空佇列殘留訊息（含系統 DLQ）
foreach ($q in @("demo.message.queue", "account.saga.queue", "transfer.saga.reply.queue", "DLQ")) {
    docker exec amqp-artemis /var/lib/artemis-instance/bin/artemis queue purge --user artemis --password artemis --name $q
}

# 停止容器（保留狀態）
docker compose -f docker-compose/artemis/docker-compose.yml down

# 停止並徹底清除資料卷（重建乾淨環境）
docker compose -f docker-compose/artemis/docker-compose.yml down -v
```

> **延伸閱讀**：多 Broker 位址語法、SQL Filter 與 Azure Service Bus 對照請見 [multi-broker-migration-guide.md](../../doc/guide/multi-broker-migration-guide.md)。
