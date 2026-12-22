# Spring Boot 4.2 通用 AMQP 1.0 重試（Retry）、死信（DLQ）與斷線重連設計文件

> **關聯文件**：[amqp-1.0-design.md](./amqp-1.0-design.md)、[amqp-1.0-plan-b-design.md](./amqp-1.0-plan-b-design.md)、[event-architecture-design.md](./event-architecture-design.md)  
> **技術基準**：Spring Boot `4.2.0` / Spring Framework `7.x`（內建 `org.springframework.core.retry.RetryTemplate`） / Spring AMQP `4.2.0`（`spring-amqp-client`） / Apache Qpid ProtonJ2 / RabbitMQ `4.x`  
> **架構規範**：嚴格遵循 `AGENTS.md`（配置集中於 `config/`、技術重試與 DLQ 零侵入 `domain/` 與 `application/`）  
> **實作狀態**：**方案 A（消費端 In-Memory Retry + 發送端暫時性重試 + ProtonJ2 Reconnect + 容器復原）與 RabbitMQ 原生 DLX/DLQ 拓撲皆已落地實作**（見 [AmqpResilienceConfiguration.java](../../src/main/java/com/example/amqp/config/config/AmqpResilienceConfiguration.java) 與 [definitions.json](../../docker-compose/rabbitmq/definitions.json)）；方案 B（Broker `x-delivery-limit` 主動重投）與應用層 Fallback DLQ 保留為選配實驗與擴充指南。

---

## 1. 設計背景與 AMQP 1.0 重試全景

### 1.1 為什麼要獨立設計 Retry？與傳統 AMQP 0.9.1 的關鍵差異

在 Spring Boot 4.2 的通用 AMQP 1.0 Starter（`spring-boot-starter-amqp` / `spring-boot-amqp`）中，官方目前提供的 `spring.amqp.listener.*` 僅涵蓋 `auto-startup`、`concurrency`、`initial-credits`、`receive-timeout`、`graceful-shutdown-period` 與 `default-requeue-rejected`，**並未內建類似舊版 `spring.rabbitmq.listener.simple.retry.*` 的 YAML 自動重試屬性**。

同時，AMQP 1.0 協議層透過 **Delivery Disposition（Settlement Outcomes）** 明確定義了消費端與 Broker 的互動語意：

| AMQP 1.0 Outcome | `AmqpAcknowledgment.Status` | Broker 端行為（以 RabbitMQ 4.x Quorum Queue 為例） |
| :--- | :--- | :--- |
| **`ACCEPTED`** | `ACCEPT` | 訊息已成功處理，自佇列永久移除 |
| **`REJECTED`** | `REJECT` | 訊息無法處理且**不重投**；若佇列有設 DLX，立即轉入死信佇列（DLQ），否則丟棄 |
| **`MODIFIED(delivery-failed=true)`** | `REQUEUE` | 訊息退回佇列重新投遞，並**遞增 `delivery-count`**；當次數超過 `x-delivery-limit` 時自動轉入 DLX/DLQ |
| **`RELEASED`** | — | 訊息原封不動釋放回佇列（不遞增 `delivery-count`）；於發送端則代表 Exchange 無任何匹配 Queue |

> **目前專案狀態**：[application.yml](../../src/main/resources/application.yml) 已將 `default-requeue-rejected` 設為 `false`，可避免毒藥訊息無限重投，但尚未掛載「有限次數退避重試」、「死信佇列（DLQ）」與「ProtonJ2 連線重連」。

### 1.2 四層韌性防護全景架構

```mermaid
flowchart TB
    subgraph L1["層級一：發送端重試 (Producer Retry)"]
        Pub["AmqpMessageProducer\n(RetryTemplate: 僅針對暫時性逾時/斷線)"]
    end

    subgraph L4["層級四：連線與容器復原 (Connection & Container Recovery)"]
        Conn["ProtonJ2 ConnectionOptions\n(idleTimeout + Exponential Reconnect)"]
        ContRec["Listener Container RecoveryBackOff\n(Receiver Link 自動重建)"]
    end

    Broker["AMQP 1.0 Broker\n(RabbitMQ 4.x / Artemis / Azure SB)"]

    subgraph L2["層級二：消費端重試 (Consumer Retry)"]
        InMem["方式 A：應用層 In-Memory Retry\n(MethodAmqpMessageListenerContainerFactory\n+ adviceChain + Spring 7 RetryTemplate)"]
        BrokerRedeliv["方式 B：Broker 端重投\n(MODIFIED + Quorum Queue x-delivery-limit)"]
    end

    subgraph L3["層級三：死信佇列 (DLQ 雙層防護)"]
        NativeDLQ["優先：Broker 原生 DLX / DLQ\n(x-dead-letter-exchange)"]
        FallbackDLQ["備援：應用層 Fallback DLQ\n(DlqMessagePublisher)"]
    end

    Pub -->|AMQP 1.0 Transfer| Broker
    Conn -.->|保護 TCP / AMQP Session| Broker
    Broker -->|Delivery + Link Credits| InMem
    Broker -.->|替代方案| BrokerRedeliv
    InMem -->|重試耗盡 / 永久性錯誤 -> REJECT| NativeDLQ
    InMem -.->|Broker 無原生 DLX 時| FallbackDLQ
    BrokerRedeliv -->|超過 x-delivery-limit| NativeDLQ
    ContRec -.->|Link 中斷自動恢復| InMem
```

---

## 2. 異常分類矩陣（重試邊界原則）

實作重試前，必須嚴格區分「**正常業務失敗**」、「**永久性程式／資料錯誤**」與「**暫時性基礎設施故障**」：

| 錯誤分類 | 本專案具體範例 | 是否重試 | 處置方式 |
| :--- | :--- | :---: | :--- |
| **正常領域失敗（SAGA 業務分支）** | 餘額不足（`AccountDebitFailedEvent`）、帳戶凍結（`AccountCreditFailedEvent`） | **否（非異常）** | 由領域邏輯轉為補償／失敗領域事件發布，消費端正常 `ACCEPT`，**絕不進入 Retry 或 DLQ** |
| **永久性錯誤（Non-Retryable）** | `IllegalArgumentException`、`InvalidAccountException`、`InvalidTransferException`、`InvalidTransferStateException`、`AccountNotFoundException`、`TransferNotFoundException`、未知事件（`InboundEventDispatcher` 拒收）、JSON 反序列化失敗 | **否（0 次重試）** | 立即終止並回覆 `REJECT`（轉入 DLQ 供人工排查），避免浪費重試時間與阻塞併發執行緒 |
| **暫時性錯誤（Transient / Retryable）** | `TransientDataAccessException`、`OptimisticLockingFailureException`、DB 連線池耗盡、外部 HTTP 503／Timeout、發布回覆事件時遭遇暫時性 `MessagePublishException` | **是（有限次數 + 指數退避 + Jitter）** | 依策略重試；成功即 `ACCEPT`，重試耗盡後回覆 `REJECT` 並轉入 DLQ |

---

## 3. 層級一：消費端重試設計（Consumer Retry）

### 3.1 三種消費端重試模式比較

| 比較項目 | 方案 A：應用層 In-Memory Retry（建議預設） | 方案 B：Broker 端重投（`MODIFIED` + `x-delivery-limit`） | 方案 C：Delay / Retry Queue（長延遲重試） |
| :--- | :--- | :--- | :--- |
| **實作機制** | `MethodAmqpMessageListenerContainerFactory.setAdviceChain(...)` + Spring 7 `RetryTemplate` | `default-requeue-rejected: true`（或手動 `Status.REQUEUE`）搭配 Quorum Queue `x-delivery-limit` | 消費失敗轉發至帶 TTL 的 Retry Queue，到期後經 DLX 回到主佇列 |
| **退避時間尺度** | 短時間（`500ms → 1s → 2s`，總計數秒內） | 立即重投（無原生指數退避，可能瞬間打爆下游） | 長時間（分鐘～小時級，不佔用消費執行緒） |
| **跨 Broker 可攜性** | **最高（100% Broker-Agnostic）** | 中（依賴 Broker 實作，RabbitMQ 4 Quorum Queue / Artemis / Service Bus 參數名各異） | 低（需維護多組拓撲或延遲外掛） |
| **執行緒／Credit 佔用** | 重試期間會佔用該 Consumer 執行緒與 1 個 Link Credit | 不佔用執行緒，但會立即排回佇列頭部造成反覆重送 | 不佔用執行緒 |
| **適用場景** | 資料庫瞬間鎖衝突、網路抖動、微服務短暫重啟 | 驗證 AMQP 1.0 `MODIFIED` + `delivery-count` 協議行為；跨節點分散重投 | 下游外部系統長時間維護（如金流維護 10 分鐘） |

> **本專案推薦策略**：以 **方案 A（應用層短退避重試）** 作為預設主幹，搭配 **Broker 原生 DLQ（`default-requeue-rejected: false`）**；另在研究實驗中可透過切換設定驗證 **方案 B（AMQP 1.0 `MODIFIED` + `x-delivery-limit`）**。

---

### 3.2 方案 A 落地設計：Spring Boot 4.2 + Spring Framework 7 `RetryTemplate`

Spring Boot 4.2（基於 Spring Framework 7）已內建 `org.springframework.core.retry.RetryTemplate` 與 `RetryPolicy.builder()`，**無需額外引入舊版 `spring-retry` 依賴**。

#### 3.2.1 在 `config/AmqpListenerRetryConfiguration.java` 掛載 `adviceChain` 與 `ErrorHandler`

```java
package com.example.amqp.config;

import com.example.amqp.domain.account.exception.AccountNotFoundException;
import com.example.amqp.domain.account.exception.InvalidAccountException;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;
import com.example.amqp.domain.transfer.exception.InvalidTransferStateException;
import com.example.amqp.domain.transfer.exception.TransferNotFoundException;
import org.aopalliance.intercept.MethodInterceptor;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.client.AmqpConnectionFactory;
import org.springframework.amqp.client.config.MethodAmqpMessageListenerContainerFactory;
import org.springframework.boot.amqp.autoconfigure.AmqpMessageListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.util.backoff.ExponentialBackOff;

import java.time.Duration;

@Configuration
public class AmqpListenerRetryConfiguration {

    @Bean
    public RetryTemplate amqpConsumerRetryTemplate(AmqpAppProperties properties) {
        AmqpAppProperties.RetryProperties retry = properties.retry();
        RetryPolicy policy = RetryPolicy.builder()
                .maxRetries(retry.consumerMaxRetries())          // 例如 3 次（加上首次共 4 次）
                .delay(retry.consumerInitialDelay())             // 例如 500ms
                .multiplier(retry.consumerMultiplier())          // 例如 2.0（500ms -> 1s -> 2s）
                .maxDelay(retry.consumerMaxDelay())              // 例如 5s
                .jitter(Duration.ofMillis(100))                  // 隨機抖動，避免重試風暴（Thundering Herd）
                .excludes(
                        IllegalArgumentException.class,
                        MessageConversionException.class,
                        InvalidAccountException.class,
                        AccountNotFoundException.class,
                        InvalidTransferException.class,
                        InvalidTransferStateException.class,
                        TransferNotFoundException.class
                )
                .build();
        return new RetryTemplate(policy);
    }

    @Bean
    public MethodAmqpMessageListenerContainerFactory amqpListenerContainerFactory(
            AmqpConnectionFactory connectionFactory,
            AmqpMessageListenerContainerFactoryConfigurer configurer,
            RetryTemplate amqpConsumerRetryTemplate) {
        MethodAmqpMessageListenerContainerFactory factory =
                new MethodAmqpMessageListenerContainerFactory(connectionFactory);
        // 保留 Spring Boot 4.2 application.yml 中所有 spring.amqp.listener.* 自動配置
        configurer.configure(factory);

        // 1. 掛載消費端重試 AOP 攔截器（僅於重試耗盡或不可重試時轉拋 AmqpRejectAndDontRequeueException）
        MethodInterceptor retryAdvice = invocation -> {
            try {
                return amqpConsumerRetryTemplate.execute(invocation::proceed);
            } catch (RetryException ex) {
                Throwable last = ex.getCause() != null ? ex.getCause() : ex;
                throw new AmqpRejectAndDontRequeueException(
                        "AMQP 1.0 consumer retry exhausted; rejecting message to DLQ", last);
            }
        };
        factory.setAdviceChain(retryAdvice);

        // 2. 配置容器層 Receiver Link 異常復原退避（Broker 斷線重啟後自動重建訂閱）
        ExponentialBackOff recoveryBackOff = new ExponentialBackOff(1_000L, 2.0);
        recoveryBackOff.setMaxInterval(30_000L);
        factory.setRecoveryBackOff(recoveryBackOff);

        return factory;
    }
}
```

#### 3.2.2 實作與營運關鍵注意事項

1. **總重試時間上限**：`maxRetries=3`、`delay=500ms`、`multiplier=2.0` 的總等待僅約 `3.5s`（遠低於 RabbitMQ Consumer Delivery Timeout 30 分鐘與 Azure Service Bus 預設 Lock Duration 30–60 秒），不會造成 Broker 誤判超時重送。
2. **重試的前提是消費冪等性**：
   - 若某次處理已送出副作用或寫入資料庫，卻在返回 `ACCEPT` 前發生例外並觸發重試，業務必須能安全重入。
   - 本專案的 `Account` 範例已透過 `AccountTransaction`（依 `transferId` 檢查）具備業務冪等；更通用的微服務建議於外層補上 `MessageDeduplicator`（依 `message-id` 去重，且僅在**非重試失敗或成功後**保留鎖定，暫時性失敗時釋放）。
3. **與 `initial-credits` 搭配**：重試退避會佔用消費者執行緒，若 `concurrency=1` 且某批毒藥訊息連續耗盡重試，會拖慢同佇列處理；應依業務 SLA 調校 `concurrency` 並確保永久性錯誤被列入 `excludes`（0 延遲立即 `REJECT`）。

---

### 3.3 方案 B 協議實驗設計：Broker 端 `MODIFIED` + `x-delivery-limit`

若要驗證 **AMQP 1.0 協議原生的 Broker 重投與 `delivery-count`** 行為，可在 RabbitMQ 4.x 執行以下實驗配置：

1. **佇列宣告**（使用 Quorum Queue 設定 `x-delivery-limit` 與 `x-dead-letter-exchange`）：
   ```powershell
   # 建立死信交換機與死信佇列
   docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" exchanges declare --name "saga.dlx" --type "direct" --durable "true"
   docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "account.saga.dlq" --type "quorum" --durable "true"
   docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "saga.dlx" --destination-type "queue" --destination "account.saga.dlq" --routing-key "account.saga.dlq"

   # 建立帶重投上限與 DLX 的業務佇列（超過 3 次重投自動進 DLQ）
   docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "account.saga.retry.demo.queue" --type "quorum" --durable "true" --arguments '{"x-dead-letter-exchange":"saga.dlx","x-dead-letter-routing-key":"account.saga.dlq","x-delivery-limit":3}'
   ```
2. **消費端行為**：
   - 方式 1：於該 Listener 使用手動確認（`@AmqpListener(autoAccept = "false")` 注入 `AmqpAcknowledgment`）：
     - 暫時性錯誤 → `acknowledgment.acknowledge(AmqpAcknowledgment.Status.REQUEUE);`（送出 `MODIFIED(delivery-failed=true)`，RabbitMQ 遞增 `delivery-count`，達 3 次自動移入 `account.saga.dlq`）。
     - 永久性錯誤 → `acknowledgment.acknowledge(AmqpAcknowledgment.Status.REJECT);`（送出 `REJECTED`，直接移入 `account.saga.dlq` 不再重投）。
   - 方式 2：全域設 `default-requeue-rejected: true`（不推薦於生產環境對所有異常啟用，除非所有佇列皆強制配置 `x-delivery-limit`，否則仍會無限重投）。

---

## 4. 層級二：死信佇列（DLQ）雙層防護設計

### 4.1 兩層策略與「二擇一原則」

| 策略 | 運作方式 | 優點 | 注意事項 |
| :--- | :--- | :--- | :--- |
| **層級 1：Broker 原生 DLX / DLQ（首選）** | 消費端送出 `REJECTED`（`AmqpRejectAndDontRequeueException`），由 Broker 依佇列規則自動路由至 DLQ | 零額外網路往返；與 Broker 交易／原訊息 Header 原子性一致；支援 RabbitMQ `x-death`、Artemis `DLQ`、Azure Service Bus `$deadletterqueue` | 須於 Broker 拓撲預先設定 DLX 與 DLQ |
| **層級 2：應用層 Fallback DLQ（備援）** | `AmqpListenerErrorHandler` 捕獲最終失敗後，呼叫 `DlqMessagePublisher`（內部走 `AmqpMessageProducer`）將原訊息附加錯誤診斷標頭發送至 `app.amqp.dlq-destination` | 不依賴 Broker 原生 DLX 設定；可攜帶完整 Java 異常類別與堆疊摘要（`x-error-class`、`x-error-message`、`x-original-destination`、`x-failed-at`） | **若 Broker 已啟用原生 DLX，必須關閉 Fallback DLQ**，避免同一筆失敗訊息在 DLQ 出現兩份 |

### 4.2 本專案 SAGA 佇列對應 DLQ 拓撲規劃

| 主佇列 | 對應 DLX | 對應 DLQ | 建議 `x-delivery-limit` |
| :--- | :--- | :--- | :---: |
| `account.saga.queue` | `saga.dlx`（Direct） | `account.saga.dlq`（Quorum） | `5`（安全保底，防消費者崩潰無限重投） |
| `transfer.saga.reply.queue` | `saga.dlx`（Direct） | `transfer.saga.reply.dlq`（Quorum） | `5` |
| `demo.message.queue` | `demo.dlx`（Direct） | `demo.message.dlq`（Quorum） | `5` |

> **DLQ 維運與重放（Replay）規範**：DLQ 不可長期放置無人監控，正式環境應對 `dlq.messages > 0` 建立告警；修復根因後，透過 Shovel 或管理端點重放回原佇列（重放前確認消費端冪等性已就位）。

---

## 5. 層級三：發送端重試設計（Producer Retry）

### 5.1 什麼情況該重試？什麼情況不該重試？

針對 [AmqpMessageProducer.java](../../src/main/java/com/example/amqp/infrastructure/messaging/producer/AmqpMessageProducer.java) 的發送失敗分類：

| 發送端錯誤類型 | 是否重試 | 原因 |
| :--- | :---: | :--- |
| `TimeoutException`（Broker Settlement 逾時） | **是（最多 2–3 次短退避）** | 常見於網路短暫抖動或 Broker 切換 Quorum Leader |
| `AmqpConnectException` / `ClientConnectionRemotelyClosedException` | **是（最多 2–3 次短退避）** | 等待 ProtonJ2 Reconnect 建立新連線後即可恢復 |
| `AmqpClientNackReceivedException`（`RELEASED` on `/exchanges/...`） | **否（已容錯放行）** | Exchange 廣播無訂閱者，非錯誤 |
| `AmqpClientNackReceivedException`（`REJECTED` / `MODIFIED`） | **否** | Exchange/Queue 不存在、權限不足或訊息不合規，重試無效 |
| `IllegalArgumentException` | **否** | 呼叫端參數錯誤 |

### 5.2 發送端重試與 `AFTER_COMMIT` 的一致性邊界

在 [DomainEventAmqpPublisher.java](../../src/main/java/com/example/amqp/infrastructure/messaging/publisher/DomainEventAmqpPublisher.java) 中，領域事件是於 **資料庫交易內寫入 `event_logs`**，並於 **`AFTER_COMMIT` 後**才呼叫 `AmqpMessageProducer.send()`：

1. **加上 Producer Retry 後**：可吸收絕大多數短暫網路抖動（1–3 秒內的 Broker 重連或 Quorum Leader 選舉），大幅降低「DB 已提交、AMQP 發送失敗」的機率。
2. **極端情境（Broker 長時間斷線，重試仍耗盡）**：
   - 由於業務資料與 `event_logs` 已經提交，此時不應回滾已提交的業務；應記錄 `ERROR` 告警並保留 `event_logs` 軌跡。
   - 若未來微服務需要 **100% At-Least-Once 嚴格投遞保證**，只需將既有 `event_logs` 擴充一個 `publish_status`（`PENDING` / `PUBLISHED` / `FAILED`）欄位與背景輪詢排程，即可平滑升級為 **Transactional Outbox Pattern**。

---

## 6. 層級四：底層連線重連（ProtonJ2 Reconnect）

Spring Boot 4.2 提供 `ConnectionOptionsCustomizer` 介面，可在 `config/AmqpClientResilienceConfiguration.java` 中直接調校 Apache Qpid ProtonJ2 底層 TCP / AMQP 1.0 連線韌性：

```java
package com.example.amqp.config;

import org.springframework.boot.amqp.autoconfigure.ConnectionOptionsCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AmqpClientResilienceConfiguration {

    @Bean
    public ConnectionOptionsCustomizer protonReconnectAndIdleCustomizer(AmqpAppProperties properties) {
        return options -> {
            AmqpAppProperties.ReconnectProperties reconnect = properties.reconnect();
            // AMQP 1.0 心跳與閒置逾時（ms），提早偵測半開 TCP 連線（Half-Open Connection）
            options.idleTimeout(reconnect.idleTimeout().toMillis());

            if (Boolean.TRUE.equals(reconnect.enabled())) {
                options.reconnectEnabled(true);
                options.reconnectOptions()
                        .reconnectDelay(Math.toIntExact(reconnect.initialDelay().toMillis()))
                        .maxReconnectDelay(Math.toIntExact(reconnect.maxDelay().toMillis()))
                        .useReconnectBackOff(true)
                        .reconnectBackOffMultiplier(2.0d)
                        // -1 表示無上限重連，避免 Broker 維護數分鐘後服務永久失聯
                        .maxReconnectAttempts(reconnect.maxAttempts());
            }
        };
    }
}
```

### ProtonJ2 Reconnect 與 Container `recoveryBackOff` 的分工

- **`ConnectionOptionsCustomizer`（ProtonJ2 連線層）**：處理底層 TCP / AMQP 1.0 Connection 斷線後的自動重連（對 `AmqpClient` 發送端與監聽器共享連線皆生效）。
- **`AmqpMessageListenerContainerFactory.setRecoveryBackOff(...)`（容器層）**：當 Receiver Link 因佇列刪除重建、權限短暫異常或 Session 重置而關閉時，由容器負責以指數退避重新開啟 Receiver Link 恢復消費。

---

## 7. 配置聚合設計（`application.yml` 與 `AmqpAppProperties`）

嚴守 `AGENTS.md` Configuration Layer 規範，所有新增參數集中於 `app.amqp.*`，並聚合至 [AmqpAppProperties.java](../../src/main/java/com/example/amqp/config/properties/AmqpAppProperties.java)：

```yaml
app:
  amqp:
    destination: ${AMQP_DESTINATION:/queues/demo.message.queue}
    send-timeout: 10s
    durable: true
    retry:
      # 消費端 In-Memory 重試設定
      consumer-enabled: true
      consumer-max-retries: 3
      consumer-initial-delay: 500ms
      consumer-multiplier: 2.0
      consumer-max-delay: 5s
      # 發送端暫時性錯誤重試設定
      producer-enabled: true
      producer-max-retries: 2
      producer-initial-delay: 300ms
      producer-multiplier: 2.0
      producer-max-delay: 2s
    dlq:
      # 預設交由 Broker 原生 DLX 處理；僅在未配置 Broker DLX 時設為 true
      fallback-enabled: false
      fallback-destination: ${AMQP_DLQ_DESTINATION:/queues/demo.message.dlq}
    reconnect:
      enabled: true
      idle-timeout: 60s
      initial-delay: 1s
      max-delay: 30s
      max-attempts: -1
```

### 六角形架構元件落點

| 分層 | 新增 / 調整檔案 | 職責 |
| :--- | :--- | :--- |
| **`config/`** | `AmqpAppProperties.java` | 新增 `RetryProperties`、`DlqProperties`、`ReconnectProperties`（附帶安全預設值，向下相容既有建構子） |
| **`config/`** | `AmqpResilienceConfiguration.java` | 集中註冊 `ConnectionOptionsCustomizer`、Producer/Consumer `RetryTemplate`、`MethodAmqpMessageListenerContainerFactory`（`adviceChain` + `recoveryBackOff`） |
| **`infrastructure/messaging/producer/`** | `AmqpMessageProducer.java` | 選配整合 Producer `RetryTemplate`（僅對暫時性逾時／連線異常重試） |
| **`infrastructure/messaging/producer/`** | `DlqMessagePublisher.java`（選配） | 當 `fallback-enabled=true` 時將最終失敗訊息加上診斷標頭送至 DLQ |
| **`domain/` & `application/`** | **零修改** | 完全維持純淨業務與技術無關性 |

---

## 8. 驗證與實驗計畫

### 8.1 離線單元測試矩陣（`.\mvnw.cmd clean test`）

| 測試類別 | 驗證情境（Gherkin） |
| :--- | :--- |
| `AmqpConsumerRetryTest` | 1. 暫時性例外第 1、2 次失敗、第 3 次成功 → 最終成功 `ACCEPT`，共執行 3 次。<br>2. 暫時性例外超過 `maxRetries`（4 次全敗）→ 拋出 `AmqpRejectAndDontRequeueException`（觸發 `REJECT` 進 DLQ）。<br>3. 永久性例外（如 `InvalidTransferException` / `IllegalArgumentException`）→ **不重試（僅執行 1 次）**直接拋出 `AmqpRejectAndDontRequeueException`。 |
| `MessagePublisherAdapterTest` | 1. `TimeoutException` 第 1 次逾時、第 2 次成功 → 發送成功不回 503。<br>2. `AmqpClientNackReceivedException(REJECTED)` → **不重試**，立即拋出 `MessagePublishException`。 |
| `AmqpModuleApplicationTests` | 驗證 `ConnectionOptionsCustomizer`、`MethodAmqpMessageListenerContainerFactory` 與 `AmqpAppProperties` 新屬性皆正確裝配。 |

### 8.2 本機 RabbitMQ 4.x AMQP 1.0 實驗驗證

1. **驗證 Broker 原生 DLQ（方案 A）**：
   - 於 `docker-compose/rabbitmq/definitions.json` 加入 `saga.dlx` 與 `account.saga.dlq`。
   - 透過 RabbitMQ Management UI 手動往 `account.saga.queue` 發送一筆帶未知 `x-event-name: UnknownEvent` 的訊息。
   - 觀察應用日誌：`InboundEventDispatcher` 拋出 `IllegalArgumentException` → **0 次重試**立即 `REJECT` → RabbitMQ Management UI 中 `account.saga.dlq` 訊息數 `+1`，原佇列清空無阻塞。
2. **驗證 ProtonJ2 斷線重連**：
   - 應用程式運行中執行 `docker restart amqp-rabbitmq4.x`。
   - 觀察日誌中 ProtonJ2 自動重連與 `recoveryBackOff` 恢復監聽器，重啟後直接執行 `test-01-transfer-happy-path.md` 仍可正常完成轉帳。
