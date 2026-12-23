# 多 Broker 遷移指南：將 RabbitMQ 4.x 替換為 ActiveMQ Artemis 或 Azure Service Bus

> **適用對象**：評估或執行將 `amqp-module` 底層 Broker 自 RabbitMQ 4.x 切換至其他 AMQP 1.0 Broker 之架構師與開發人員  
> **關聯文件**：[amqp-1.0-design.md](../design/amqp-1.0-design.md)、[amqp-priority.md](../knowledge/amqp-priority.md)、[amqp-retry-dlq-reconnect-design.md](../design/amqp-retry-dlq-reconnect-design.md)

---

## 1. 核心結論：真的只要換 IP 就好嗎？

**答案是「不是只換 IP 就好，但核心業務與架構程式碼幾乎完全不用改」。**

因為本專案採用 **方案 B：通用 AMQP 1.0（`spring-boot-starter-amqp` / Apache Qpid ProtonJ2）**，不依賴任何 RabbitMQ 專屬 API，因此替換 Broker 時的工作量分布如下：

| 層面 | 變動程度 | 具體內容 |
| :--- | :---: | :--- |
| **業務與核心架構層**<br>（`pom.xml`、`domain/`、`application/`、`persistence/`、`adapter/`、`InboundEventDispatcher`、`RetryTemplate`） | **0%（完全不改）** | 維持同一個 `spring-boot-starter-amqp` 與全部 Java 業務邏輯 |
| **設定檔與 Broker 拓撲**<br>（`application-*.yml`、Broker Exchange/Topic/Subscription/DLQ 設定） | **~90%（主要調整點）** | 連線資訊、TLS/認證、**AMQP 1.0 位址命名慣例**、Pub/Sub 路由篩選規則、DLQ 設定 |
| **表現層與連線客製微調**<br>（2–3 處 RabbitMQ 預設假設） | **~10%（一次性抽離即可）** | ① Listener 監聽位址外部化、② Azure Service Bus 啟用 ProtonJ2 `sslEnabled(true)`、③ 評估目標 Broker 是否支援 Priority |

> **核心原因**：AMQP 1.0 標準協議統一了「連線、Frame、Settlement、Header、Application Properties」，但**刻意不統一各 Broker 的「位址命名語法（Addressing）」與「Pub/Sub 路由拓撲模型」**——因此換 Broker 時不能只改 IP，還必須配合目標 Broker 調整位址與拓撲規則。

---

## 2. 三大 AMQP 1.0 Broker 關鍵差異總表

| 比較項目 | RabbitMQ 4.x（目前預設） | Apache ActiveMQ Artemis（註 1） | Azure Service Bus |
| :--- | :--- | :--- | :--- |
| **預設埠號** | `5672` (AMQP) / `5671` (AMQPS) | `5672`（或 `61616` 多協議埠） | **`5671`（強制 TLS / AMQPS，不開明文埠）** |
| **認證機制** | Username / Password（SASL PLAIN） | Username / Password（預設 `artemis`/`artemis`） | SAS Policy Name（`username`）+ SAS Key（`password`） |
| **點對點 Queue 位址** | `/queues/<queue-name>` | `<queue-name>`（無前綴） | `<queue-name>`（無前綴） |
| **Pub/Sub 發送位址** | `/exchanges/<exchange>/<routing-key>` | `<address-name>`（Multicast Address） | `<topic-name>`（需 Standard / Premium Tier） |
| **Pub/Sub 消費位址** | `/queues/<bound-queue>` | `<address>::<queue>`（FQQN）或 `<queue>` | **`<topic-name>/Subscriptions/<sub-name>`** |
| **事件路由篩選方式** | Topic Exchange **Routing Key**（如 `account.debited`） | Address + **AMQP SQL Filter**（篩選 `x-event-name` 標頭） | Subscription **SQL Filter**（篩選 `x-event-name` 標頭） |
| **零訂閱者發送回傳** | 回覆 **`RELEASED`**（故本專案有 `/exchanges/` 容錯） | 通常回覆 `ACCEPTED`（視 `send-to-dla-on-no-route`） | 回覆 `ACCEPTED` |
| **AMQP 1.0 Priority（0–9）** | Quorum Queue 支援高/低兩階（`0–4` vs `5–9`） | **完整支援 0–9 級優先級** | **不支援！**（`priority` 會被忽略；需拆獨立佇列／訂閱） |
| **原生 DLQ 機制** | Quorum Queue 設定 `x-dead-letter-exchange` + `x-delivery-limit` | `address-settings` 設定 `dead-letter-address` + `max-delivery-attempts` | **原生內建 `$deadletterqueue`**（收到 `REJECTED` 或超限自動移入） |
| **消費鎖／逾時限制** | Consumer Delivery Timeout 預設 30 分鐘 | 無短時間強制鎖逾期 | **Lock Duration 預設 30–60 秒**（重試總耗時不可超過！） |

> **註 1（ActiveMQ Classic vs. Artemis）**：
> - Apache 官方推薦新專案使用 **ActiveMQ Artemis**（原生 AMQP 1.0 支援最完整）。
> - 若對接舊版 **ActiveMQ Classic（5.x / 6.x）**，AMQP 1.0 位址需帶前綴 **`queue://<name>`** 與 **`topic://<name>`**，且無原生 Topic Exchange Routing Key，須改用 Virtual Topics 或 AMQP Selector。

---

## 3. 本專案程式碼現況盤點（已全面完成外部化抽離！）

本專案已完成兩項跨 Broker 外部化改造，目前**無須修改任何 Java 程式碼，僅需修改 [application.yml](../../src/main/resources/application.yml) 的 `spring.profiles.active`（`rabbitmq` ↔ `artemis`）或環境變數 `AMQP_BROKER`** 即可切換底層 MQ：

### 已完成項目 1：SAGA Listener 監聽位址外部化（`app.amqp.listeners.*`）

- [AccountSagaAmqpListener.java](../../src/main/java/com/example/amqp/presentation/listener/account/AccountSagaAmqpListener.java)：`@AmqpListener(addresses = "${app.amqp.listeners.account-saga:/queues/account.saga.queue}")`
- [TransferSagaReplyAmqpListener.java](../../src/main/java/com/example/amqp/presentation/listener/transfer/TransferSagaReplyAmqpListener.java)：`@AmqpListener(addresses = "${app.amqp.listeners.transfer-saga-reply:/queues/transfer.saga.reply.queue}")`
- 已內建 [application-rabbitmq.yml](../../src/main/resources/application-rabbitmq.yml) 與 [application-artemis.yml](../../src/main/resources/application-artemis.yml) 兩份完整 Profile 設定檔。

### 已完成項目 2：ProtonJ2 TLS 加密開關（`app.amqp.ssl-enabled`）

Spring Boot `4.2.0` 的 `AmqpProperties`（`spring.amqp.*`）尚未內建 `spring.amqp.ssl.enabled`，本專案已於 [AmqpAppProperties.java](../../src/main/java/com/example/amqp/config/properties/AmqpAppProperties.java) 與 [AmqpResilienceConfiguration.java](../../src/main/java/com/example/amqp/config/config/AmqpResilienceConfiguration.java) 內建 `app.amqp.ssl-enabled`（環境變數 `AMQP_SSL_ENABLED`，預設 `false`），啟用後自動對 ProtonJ2 套用 `options.sslEnabled(true)`（適用於 AMQPS `5671`，含 Azure Service Bus）。

### 附註：`AmqpMessageProducer` 中的 `/exchanges/` 判斷（無須修改）

[AmqpMessageProducer.java](../../src/main/java/com/example/amqp/infrastructure/messaging/producer/AmqpMessageProducer.java#L38) 的 `EXCHANGE_ADDRESS_PREFIX = "/exchanges/"` 是為了容錯 RabbitMQ 4.x 在「Exchange 無綁定任何 Queue 時回覆 `RELEASED`」的特殊行為：
- **ActiveMQ Artemis** 與 **Azure Service Bus** 發往 Topic 即使無訂閱者亦預設回 `ACCEPTED`，完全不會觸發此分支，**無任何副作用，可原封不動保留**。

---

## 4. 遷移實戰 A：替換為 Apache ActiveMQ Artemis

### 4.1 啟動本機 Artemis（已內建 `docker-compose/artemis/` 雙檔模式）

本專案提供 [docker-compose.yml](../../docker-compose/artemis/docker-compose.yml)（純淨空白）與 [docker-compose.saga.yml](../../docker-compose/artemis/docker-compose.saga.yml)（掛載 [broker.properties](../../docker-compose/artemis/broker.properties)，自動建立 `demo.message.queue`、`transfer.topic::account.saga.queue`、`account.topic::transfer.saga.reply.queue` 含 `"x-event-name"` SQL Filter 與 DLQ `maxDeliveryAttempts=5`；Console 位於 `http://localhost:8161/console`）：

```powershell
# 方式 1（純淨空白啟動，再手動透過 artemis CLI 建置拓撲）：
# 若 RabbitMQ 正在佔用 5672，請先停止 RabbitMQ 或設定 $env:ARTEMIS_AMQP_PORT="5673"
docker compose -f docker-compose/artemis/docker-compose.yml up -d

# 方式 2（疊加覆寫檔，一鍵自動載入完整 SAGA 拓撲）：
docker compose -f docker-compose/artemis/docker-compose.yml -f docker-compose/artemis/docker-compose.saga.yml down -v
docker compose -f docker-compose/artemis/docker-compose.yml -f docker-compose/artemis/docker-compose.saga.yml up -d
```

### 4.2 新增 `application-artemis.yml`

```yaml
spring:
  amqp:
    host: ${AMQP_HOST:localhost}
    port: ${AMQP_PORT:5672}
    username: ${AMQP_USERNAME:artemis}
    password: ${AMQP_PASSWORD:artemis}

app:
  amqp:
    destination: ${AMQP_DESTINATION:demo.message.queue}
    listeners:
      # Artemis 透過 FQQN (<address>::<queue>) 消費 Multicast Subscription
      account-saga: transfer.topic::account.saga.queue
      transfer-saga-reply: account.topic::transfer.saga.reply.queue
    domain-events:
      # 統一發往 Multicast Address，由 Artemis Queue Filter 依 x-event-name 分流
      routes:
        AccountCreatedEvent: account.topic
        AccountDebitedEvent: account.topic
        AccountDebitFailedEvent: account.topic
        AccountCreditedEvent: account.topic
        AccountCreditFailedEvent: account.topic
        AccountRefundedEvent: account.topic
        TransferRequestedEvent: transfer.topic
        TransferDebitedEvent: transfer.topic
        TransferCompensationStartedEvent: transfer.topic
        TransferCompletedEvent: transfer.topic
        TransferFailedEvent: transfer.topic
```

### 4.3 Artemis 端拓撲設定重點（`broker.xml`）

在 Artemis 中透過 **Application Property Filter（篩選 `"x-event-name"`）** 取代 RabbitMQ 的 Routing Key 綁定（天然與本專案 `AmqpMessageHeaders.EVENT_NAME` 完美契合；注意因 `x-event-name` 含連字號 `-`，依 Artemis SQL-92 Selector 語法必須以雙引號包覆，XML 內寫作 `&quot;x-event-name&quot;`）：

```xml
<addresses>
  <address name="transfer.topic">
    <multicast>
      <queue name="account.saga.queue">
        <filter string="&quot;x-event-name&quot; IN ('TransferRequestedEvent','TransferDebitedEvent','TransferCompensationStartedEvent')"/>
      </queue>
    </multicast>
  </address>
  <address name="account.topic">
    <multicast>
      <queue name="transfer.saga.reply.queue">
        <filter string="&quot;x-event-name&quot; IN ('AccountDebitedEvent','AccountDebitFailedEvent','AccountCreditedEvent','AccountCreditFailedEvent','AccountRefundedEvent')"/>
      </queue>
    </multicast>
  </address>
</addresses>
```

---

## 5. 遷移實戰 B：替換為 Azure Service Bus

### 5.1 Azure 端前置拓撲（Azure CLI 範例）

> **層級提醒**：使用 Topic / Subscription 須選擇 **Standard** 或 **Premium** Tier（Basic Tier 僅支援 Queue）。

```bash
# 1. 建立兩個 Topic 與對應 Subscription
az servicebus topic create --resource-group <rg> --namespace-name <ns> --name transfer.topic
az servicebus topic create --resource-group <rg> --namespace-name <ns> --name account.topic

az servicebus topic subscription create --resource-group <rg> --namespace-name <ns> --topic-name transfer.topic --name account-saga-sub --max-delivery-count 5
az servicebus topic subscription create --resource-group <rg> --namespace-name <ns> --topic-name account.topic --name transfer-saga-reply-sub --max-delivery-count 5

# 2. 移除預設 Match-All 規則，改以 x-event-name SQL Filter 精準過濾（避免 AccountCreatedEvent 誤入回覆訂閱）
az servicebus topic subscription rule delete --resource-group <rg> --namespace-name <ns> --topic-name transfer.topic --subscription-name account-saga-sub --name '$Default'
az servicebus topic subscription rule create --resource-group <rg> --namespace-name <ns> --topic-name transfer.topic --subscription-name account-saga-sub --name SagaAccountEvents \
  --filter-sql-expression "user.[x-event-name] IN ('TransferRequestedEvent','TransferDebitedEvent','TransferCompensationStartedEvent')"

az servicebus topic subscription rule delete --resource-group <rg> --namespace-name <ns> --topic-name account.topic --subscription-name transfer-saga-reply-sub --name '$Default'
az servicebus topic subscription rule create --resource-group <rg> --namespace-name <ns> --topic-name account.topic --subscription-name transfer-saga-reply-sub --name SagaTransferReplies \
  --filter-sql-expression "user.[x-event-name] IN ('AccountDebitedEvent','AccountDebitFailedEvent','AccountCreditedEvent','AccountCreditFailedEvent','AccountRefundedEvent')"
```

### 5.2 新增 `application-servicebus.yml`

```yaml
spring:
  amqp:
    host: ${AMQP_HOST}                # 例如 my-namespace.servicebus.windows.net
    port: 5671                        # Azure Service Bus 強制 AMQPS 5671
    username: ${AMQP_USERNAME}        # SharedAccessKeyName（例如 RootManageSharedAccessKey）
    password: ${AMQP_PASSWORD}        # SharedAccessKey（不可寫死於版控，一律環境變數注入）
    listener:
      # Azure Service Bus 建議調低 initial-credits，避免大量訊息在 Lock Duration 內來不及處理而鎖過期
      initial-credits: 20

app:
  amqp:
    ssl-enabled: true                 # 搭配 ConnectionOptionsCustomizer 啟用 ProtonJ2 TLS
    destination: ${AMQP_DESTINATION:demo.message.queue}
    listeners:
      account-saga: transfer.topic/Subscriptions/account-saga-sub
      transfer-saga-reply: account.topic/Subscriptions/transfer-saga-reply-sub
    domain-events:
      routes:
        AccountCreatedEvent: account.topic
        AccountDebitedEvent: account.topic
        AccountDebitFailedEvent: account.topic
        AccountCreditedEvent: account.topic
        AccountCreditFailedEvent: account.topic
        AccountRefundedEvent: account.topic
        TransferRequestedEvent: transfer.topic
        TransferDebitedEvent: transfer.topic
        TransferCompensationStartedEvent: transfer.topic
        TransferCompletedEvent: transfer.topic
        TransferFailedEvent: transfer.topic
```

### 5.3 遷移至 Azure Service Bus 的 3 個專屬注意事項

1. **Priority（優先級）替代方案**：Azure Service Bus **不支援** AMQP 1.0 `priority` 佇列插隊；若高優先級補償事件必須嚴格搶先處理，請改拆出獨立的 `transfer.compensation.topic`（或高優先級 Subscription）並配置專屬高併發 Listener。
2. **Lock Duration 與 Retry 上限**：Service Bus 預設單筆鎖定時間為 `30–60s`，本專案方案 A 消費端重試（`500ms + 1s + 2s ≈ 3.5s`）安全落在鎖定窗口內；切勿將 `consumer-max-retries` 或 `consumer-max-delay` 調大到超過 Lock Duration。
3. **DLQ 免額外建置**：當消費端拋出 `AmqpRejectAndDontRequeueException` 送出 `REJECTED` 時，Azure Service Bus 會自動移入該 Subscription 內建的 **`$deadletterqueue`**，不需手動宣告 DLX。

---

## 6. 多 Broker 遷移前檢核清單（Checklist）

- [ ] **連線與加密**：確認 Host、Port（明文 `5672` vs. TLS `5671`）、SASL 帳密與 ProtonJ2 `options.sslEnabled(true)`。
- [ ] **位址格式外部化**：確認 `@AmqpListener` 皆已改為 `${app.amqp.listeners.*}`，且 `app.amqp.domain-events.routes.*` 已換成目標 Broker 位址語法。
- [ ] **Pub/Sub 路由過濾**：確認無 Routing Key 的 Broker（Artemis / Service Bus）已設定依 `x-event-name` 過濾的 Filter，防止 `AccountCreatedEvent` 誤入 SAGA 回覆通道。
- [ ] **DLQ 驗證**：發送一筆 `x-event-name: UnknownEvent` 確認 0 次重試即 `REJECTED` 並落入目標 Broker 的原生 DLQ（Artemis `DLQ` / Service Bus `$deadletterqueue`）。
- [ ] **Priority 與 Lock Timeout**：確認業務是否依賴優先級插隊（若遷往 Service Bus 須改拆佇列），並確認消費端重試總耗時小於 Broker Lock / Delivery Timeout。
