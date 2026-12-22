package com.example.amqp.infrastructure.messaging.producer;

import com.example.amqp.application.exception.MessagePublishException;
import com.example.amqp.config.properties.AmqpAppProperties;
import com.example.amqp.infrastructure.messaging.contract.constant.AmqpMessageHeaders;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpMessagePayload;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpOutboundMessage;
import lombok.extern.slf4j.Slf4j;
import org.apache.qpid.protonj2.client.DeliveryState;
import org.springframework.amqp.client.AmqpClient;
import org.springframework.amqp.client.AmqpClientNackReceivedException;
import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryTemplate;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * AMQP 1.0 出站訊息發送元件（Broker 介接模組）。
 *
 * <p>封裝 Spring Boot 4.2 通用 AMQP 1.0 的 {@link AmqpClient}（底層為 Apache Qpid ProtonJ2），
 * 作為全系統唯一的 AMQP 1.0 出站發信機，同時服務兩條出站路徑：</p>
 * <ul>
 *   <li>{@code BaseEvent} 路徑：由 {@code MessagePublisherAdapter} 呼叫。</li>
 *   <li>{@code DomainEvent} 路徑：由各 Aggregate 持久化適配器搭配交易後橋接器呼叫。</li>
 * </ul>
 */
@Slf4j
public class AmqpMessageProducer {

    /**
     * RabbitMQ 4.x 等 AMQP 1.0 Broker 的 Exchange Pub/Sub 位址前綴。
     */
    private static final String EXCHANGE_ADDRESS_PREFIX = "/exchanges/";

    /**
     * Spring Boot 4.2 自動裝配的通用 AMQP 1.0 Fluent 客戶端。
     */
    private final AmqpClient amqpClient;

    /**
     * 應用程式自訂 AMQP 設定屬性（提供預設持久化旗標與 Settlement 確認逾時上限）。
     */
    private final AmqpAppProperties properties;

    /**
     * 選填之發送端暫時性錯誤重試模板（為 {@code null} 時採單次發送不重試）。
     */
    private final RetryTemplate producerRetryTemplate;

    /**
     * 建立 AMQP 1.0 出站訊息發送元件（預設單次發送不重試，適合單元測試或簡易場景）。
     *
     * @param amqpClient Spring Boot 4.2 自動裝配之通用 AMQP 1.0 客戶端
     * @param properties 應用程式 AMQP 設定屬性
     */
    public AmqpMessageProducer(AmqpClient amqpClient, AmqpAppProperties properties) {
        this(amqpClient, properties, null);
    }

    /**
     * 建立具備暫時性錯誤重試能力之 AMQP 1.0 出站訊息發送元件。
     *
     * @param amqpClient            Spring Boot 4.2 自動裝配之通用 AMQP 1.0 客戶端
     * @param properties            應用程式 AMQP 設定屬性
     * @param producerRetryTemplate 發送端重試模板（可為 {@code null} 以停用重試）
     */
    public AmqpMessageProducer(
            AmqpClient amqpClient,
            AmqpAppProperties properties,
            RetryTemplate producerRetryTemplate) {
        this.amqpClient = amqpClient;
        this.properties = properties;
        this.producerRetryTemplate = producerRetryTemplate;
    }

    /**
     * 同步發送出站封裝並於限定逾時內等待 Broker 完成 AMQP 1.0 Settlement 確認。
     *
     * <p>若已注入 {@code producerRetryTemplate}，當遭遇暫時性逾時或底層連線異常時會依重試策略自動重試；
     * 參數驗證錯誤與 Broker 實質拒收（{@code REJECTED}）則不會重試。</p>
     *
     * @param message 出站發送封裝（含目標位址、JSON 主體、獨立標頭與選填持久化設定）
     * @throws IllegalArgumentException 當 {@code message}、目標位址或主體無效時拋出
     * @throws MessagePublishException  當 Broker 拒收、確認逾時或傳輸異常時拋出
     */
    public void send(AmqpOutboundMessage message) {
        // 1. 執行參數前置防呆，避免無效請求進入重試鏈或底層 AMQP 客戶端
        validateMessage(message);
        if (producerRetryTemplate == null) {
            sendOnce(message);
            return;
        }
        try {
            producerRetryTemplate.execute(() -> {
                sendOnce(message);
                return null;
            });
        } catch (RetryException ex) {
            Throwable root = ex.getCause() != null ? ex.getCause() : ex;
            if (root instanceof MessagePublishException publishEx) {
                throw publishEx;
            }
            AmqpMessagePayload body = message.body();
            throw new MessagePublishException(
                    body.id(),
                    message.destination(),
                    buildFailureMessage(body.id(), root),
                    root);
        }
    }

    private void sendOnce(AmqpOutboundMessage message) {
        AmqpMessagePayload body = message.body();
        String destination = message.destination();
        long timeoutMs = properties.sendTimeout().toMillis();

        try {
            // 2. 送出訊息並於限定逾時內阻塞等待 Broker 回覆 Disposition（true 代表 Accepted）
            Boolean accepted = dispatch(message).get(timeoutMs, TimeUnit.MILLISECONDS);
            // 3. 嚴格確認 Broker 是否真正接受，避免靜默遺失訊息
            verifyAccepted(accepted, body.id(), destination);
                log.info("Published AMQP 1.0 message id={} targetId={} priority={} correlationId={} to destination={}",
                    body.id(), body.targetId(), body.priority(), body.correlationId(), destination);
        } catch (TimeoutException ex) {
            log.error("Timed out waiting for AMQP 1.0 broker settlement id={} destination={} after {}ms",
                    body.id(), destination, timeoutMs, ex);
            // 逾時未收到 Broker 確認，包裝為統一領域／應用發布例外供呼叫端決定重試或回報 503
            throw new MessagePublishException(
                    body.id(),
                    destination,
                    "Timed out waiting for AMQP 1.0 broker settlement after " + timeoutMs + "ms",
                    ex);
        } catch (InterruptedException ex) {
            // 還原執行緒中斷狀態，遵守 Java 並發規範
            Thread.currentThread().interrupt();
            log.error("Interrupted while waiting for AMQP 1.0 broker settlement id={} destination={}",
                    body.id(), destination, ex);
            throw new MessagePublishException(
                    body.id(),
                    destination,
                    "Interrupted while waiting for AMQP 1.0 broker settlement",
                    ex);
        } catch (ExecutionException ex) {
            // 拆解 CompletableFuture 外層包裝，保留實際底層傳輸例外原因
            Throwable cause = unwrapCause(ex);
            if (isUnroutableExchangeRelease(destination, cause)) {
                log.warn(
                        "AMQP 1.0 Pub/Sub message id={} targetId={} to exchange destination={} was settled as RELEASED "
                                + "(no queue currently bound to this routing key); continuing without failing publish",
                        body.id(), body.targetId(), destination);
                return;
            }
            log.error("Failed to publish AMQP 1.0 message id={} destination={}: {}",
                    body.id(), destination, cause.getMessage(), cause);
            throw new MessagePublishException(
                    body.id(),
                    destination,
                    buildFailureMessage(body.id(), cause),
                    cause);
        }
    }

    /**
     * 使用系統預設持久化設定同步發送至指定位址的便利方法（便於未來 {@code DomainEvent} 橋接器呼叫）。
     *
     * @param destination 目標 AMQP 1.0 位址
     * @param body        出站 JSON 主體
     */
    public void send(String destination, AmqpMessagePayload body) {
        send(new AmqpOutboundMessage(destination, body));
    }

    /**
     * 非同步發送出站封裝並回傳確認結果的 {@link CompletableFuture}（內建逾時保護）。
     *
     * <p>適合高吞吐或批次發布場景；所有底層異常與逾時皆會統一轉換為 {@link MessagePublishException}。</p>
     *
     * @param message 出站發送封裝
     * @return 非同步確認結果；失敗時將以 {@link MessagePublishException} 異常結束
     * @throws IllegalArgumentException 當 {@code message}、目標位址或主體無效時立即拋出
     */
    public CompletableFuture<Void> sendAsync(AmqpOutboundMessage message) {
        validateMessage(message);
        AmqpMessagePayload body = message.body();
        String destination = message.destination();
        long timeoutMs = properties.sendTimeout().toMillis();

        return dispatch(message)
                // 掛載非同步逾時保護，避免 Broker 無回應時 Future 永久懸掛
                .orTimeout(timeoutMs, TimeUnit.MILLISECONDS)
                .handle((accepted, throwable) -> {
                    if (throwable != null) {
                        // 拆解非同步鏈路常見的 CompletionException，避免重複包裝 MessagePublishException
                        Throwable root = unwrapCause(throwable);
                        if (isUnroutableExchangeRelease(destination, root)) {
                            log.warn(
                                    "AMQP 1.0 async Pub/Sub message id={} targetId={} to exchange destination={} "
                                            + "was settled as RELEASED (no queue currently bound to this routing key); "
                                            + "continuing without failing publish",
                                    body.id(), body.targetId(), destination);
                            return null;
                        }
                        if (root instanceof MessagePublishException publishEx) {
                            throw publishEx;
                        }
                        log.error("Async AMQP 1.0 publish failed for message id={} destination={}: {}",
                                body.id(), destination, root.getMessage(), root);
                        throw new MessagePublishException(
                                body.id(),
                                destination,
                                buildFailureMessage(body.id(), root),
                                root);
                    }
                    verifyAccepted(accepted, body.id(), destination);
                    log.info(
                            "Published AMQP 1.0 message asynchronously id={} targetId={} priority={} correlationId={} to destination={}",
                            body.id(), body.targetId(), body.priority(), body.correlationId(), destination);
                    return null;
                });
    }

    /**
     * 透過 {@link AmqpClient} Fluent API 組裝 AMQP 1.0 訊息並實際派送至 Broker。
     *
     * <p>將 {@code id}、{@code durable}、{@code priority} 寫入 AMQP 1.0 標準 Header / Properties Section，
     * 並將系統追蹤鍵與自訂 {@code headers} 寫入 Application Properties（不重複塞入 JSON Body）。</p>
     *
     * @param message 已經驗證的出站發送封裝
     * @return 代表 Broker 是否接受該筆傳送（Accepted）的非同步結果
     */
    private CompletableFuture<Boolean> dispatch(AmqpOutboundMessage message) {
        AmqpMessagePayload body = message.body();
        // 若單筆封裝未顯式指定 durable，則回退採用 app.amqp.durable 系統預設值
        boolean durable = (message.durable() != null)
                ? message.durable()
                : Boolean.TRUE.equals(properties.durable());

        // 寫入 AMQP 1.0 標準屬性（message-id、durable、priority）與系統固定追蹤標頭
        AmqpClient.SendSpec.ConvertAndSendSpec spec = amqpClient.to(message.destination())
                .body(body)
                .messageId(body.id())
                .durable(durable)
                .priority(body.priority())
                .header(AmqpMessageHeaders.TARGET_ID, body.targetId())
                .header(AmqpMessageHeaders.SCHEMA_VERSION, body.schemaVersion())
                .header(AmqpMessageHeaders.CORRELATION_ID, body.correlationId());

        // 附加呼叫端額外提供的自訂標頭（略過 null 鍵值以防 AMQP 協定編碼錯誤）
        for (Map.Entry<String, Object> entry : message.headers().entrySet()) {
            if (entry.getKey() != null && entry.getValue() != null) {
                spec = spec.header(entry.getKey(), entry.getValue());
            }
        }
        return spec.send();
    }

    /**
     * 驗證出站發送封裝的必要欄位，確保目標位址、主體與訊息識別碼均非空。
     *
     * @param message 待驗證的出站發送封裝
     * @throws IllegalArgumentException 當任一必要欄位缺失或為空白時拋出
     */
    private void validateMessage(AmqpOutboundMessage message) {
        if (message == null) {
            throw new IllegalArgumentException("AmqpOutboundMessage must not be null");
        }
        if (message.destination() == null || message.destination().isBlank()) {
            throw new IllegalArgumentException("AmqpOutboundMessage.destination must not be blank");
        }
        if (message.body() == null) {
            throw new IllegalArgumentException("AmqpOutboundMessage.body must not be null");
        }
        if (message.body().id() == null || message.body().id().isBlank()) {
            throw new IllegalArgumentException("AmqpMessagePayload.id must not be blank");
        }
    }

    /**
     * 驗證 Broker 回覆的 AMQP 1.0 Settlement 確認結果。
     *
     * @param accepted    Broker 是否接受訊息（{@code true} 表示 Accepted；{@code false} 或 {@code null} 表示 Rejected / Released）
     * @param messageId   訊息唯一識別碼
     * @param destination 目標 AMQP 1.0 位址
     * @throws MessagePublishException 當 Broker 未明確接受訊息時拋出
     */
    private void verifyAccepted(Boolean accepted, String messageId, String destination) {
        if (!Boolean.TRUE.equals(accepted)) {
            throw new MessagePublishException(
                    messageId,
                    destination,
                    "Broker did not accept AMQP 1.0 message id=" + messageId);
        }
    }

    /**
     * 判斷是否為發送至 AMQP 1.0 Exchange（Pub/Sub 廣播）時，因目前無任何 Queue 綁定該 Routing Key
     * 而由 Broker（如 RabbitMQ 4.x）回覆 {@code RELEASED} 之非致命情境。
     *
     * <p>在事件驅動架構（EDA）下，領域事件廣播至 Topic Exchange 時（例如 {@code AccountCreatedEvent}、
     * {@code TransferCompletedEvent}、{@code TransferFailedEvent}）允許當下沒有任何下游消費者訂閱；
     * 但若目標為點對點佇列（{@code /queues/...}）或 Broker 回覆 {@code REJECTED} / {@code MODIFIED}
     * 等實質拒收狀態，仍視為發布失敗並拋出 {@link MessagePublishException}。</p>
     *
     * @param destination 目標 AMQP 1.0 位址
     * @param cause       底層例外原因
     * @return 若為 Exchange 無訂閱者觸發之 {@code RELEASED} 則回傳 {@code true}
     */
    private boolean isUnroutableExchangeRelease(String destination, Throwable cause) {
        if (destination == null || !destination.startsWith(EXCHANGE_ADDRESS_PREFIX)) {
            return false;
        }
        if (!(cause instanceof AmqpClientNackReceivedException nackEx)) {
            return false;
        }
        String message = nackEx.getMessage();
        return message != null && message.contains(DeliveryState.Type.RELEASED.name());
    }

    /**
     * 遞迴拆解 {@link ExecutionException} 與 {@link CompletionException} 外層包裝，取得實際底層例外原因。
     *
     * @param throwable 原始捕獲之例外
     * @return 拆解後的底層例外
     */
    private Throwable unwrapCause(Throwable throwable) {
        Throwable current = throwable;
        while ((current instanceof ExecutionException || current instanceof CompletionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    /**
     * 組合包含訊息識別碼與底層錯誤摘要的發布失敗訊息。
     *
     * @param messageId 訊息唯一識別碼
     * @param cause     底層例外原因
     * @return 格式化後的錯誤訊息
     */
    private String buildFailureMessage(String messageId, Throwable cause) {
        String reason = (cause != null && cause.getMessage() != null && !cause.getMessage().isBlank())
                ? ": " + cause.getMessage()
                : "";
        return "Failed to publish AMQP 1.0 message id=" + messageId + reason;
    }
}
