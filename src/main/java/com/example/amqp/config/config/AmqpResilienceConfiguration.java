package com.example.amqp.config.config;

import com.example.amqp.application.exception.MessagePublishException;
import com.example.amqp.config.properties.AmqpAppProperties;
import com.example.amqp.domain.account.exception.AccountNotFoundException;
import com.example.amqp.domain.account.exception.InvalidAccountException;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;
import com.example.amqp.domain.transfer.exception.InvalidTransferStateException;
import com.example.amqp.domain.transfer.exception.TransferNotFoundException;
import lombok.extern.slf4j.Slf4j;
import org.aopalliance.intercept.MethodInterceptor;
import org.apache.qpid.protonj2.client.Delivery;
import org.apache.qpid.protonj2.client.exceptions.ClientException;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.client.AmqpClientNackReceivedException;
import org.springframework.amqp.client.AmqpConnectionFactory;
import org.springframework.amqp.client.config.MethodAmqpMessageListenerContainerFactory;
import org.springframework.amqp.core.AmqpAcknowledgment;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.amqp.autoconfigure.AmqpMessageListenerContainerFactoryConfigurer;
import org.springframework.boot.amqp.autoconfigure.ConnectionOptionsCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.retry.RetryException;
import org.springframework.core.retry.RetryListener;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.core.retry.Retryable;
import org.springframework.messaging.converter.MessageConversionException;
import org.springframework.util.backoff.ExponentialBackOff;

import java.time.Duration;

/**
 * AMQP 1.0 韌性配置（方案 A：應用層 In-Memory Retry + ProtonJ2 Reconnect + 容器自動復原）。
 *
 * <p>集中於 {@code config/config/} 層（Configuration Layer），以零侵入 {@code domain/} 與 {@code application/}
 * 的方式提供三層韌性保護：</p>
 * <ol>
 *   <li><strong>消費端重試</strong>：透過 Spring Framework 7 內建 {@link RetryTemplate} 與
 *       {@link MethodAmqpMessageListenerContainerFactory#setAdviceChain} 對暫時性故障進行有限次指數退避重試；
 *       永久性領域／驗證異常 0 次重試，最終皆轉拋 {@link AmqpRejectAndDontRequeueException}（送出 AMQP 1.0 {@code REJECTED}，
 *       搭配 Broker 原生 DLX 自動路由至死信佇列）。</li>
 *   <li><strong>發送端重試</strong>：針對 {@link MessagePublishException} 中屬暫時性逾時或連線瞬斷者進行短退避重試；
 *       Broker 實質拒收（{@code REJECTED}）與參數錯誤不重試。</li>
 *   <li><strong>底層連線與容器復原</strong>：透過 {@link ConnectionOptionsCustomizer} 配置 Qpid ProtonJ2
 *       心跳逾時與指數退避斷線重連，並為監聽容器設定 {@link ExponentialBackOff} 自動重建 Receiver Link。</li>
 * </ol>
 */
@Slf4j
@Configuration
public class AmqpResilienceConfiguration {

    /**
     * 消費端退避重試的最大隨機抖動（Jitter）上限，用於分散多消費者同時重試的尖峰（避免重試風暴）。
     */
    private static final Duration CONSUMER_MAX_JITTER = Duration.ofMillis(100);

    /**
     * 發送端退避重試的最大隨機抖動（Jitter）上限，避免多筆並發發布在瞬斷後同時撞擊 Broker。
     */
    private static final Duration PRODUCER_MAX_JITTER = Duration.ofMillis(50);

    /**
     * 客製化 Apache Qpid ProtonJ2 連線參數（心跳逾時、斷線自動重連與連線生命週期日誌）。
     *
     * <p>此客製化器由 Spring Boot 4.2 的 {@code AmqpAutoConfiguration} 自動偵測並套用於底層
     * {@code AmqpConnectionFactory}，同時保護發送端（{@code AmqpClient}）與消費端（{@code @AmqpListener}）共用連線。</p>
     *
     * @param properties AMQP 模組聚合設定屬性（讀取 {@code app.amqp.reconnect.*}）
     * @return {@link ConnectionOptionsCustomizer} 實例
     */
    @Bean
    public ConnectionOptionsCustomizer protonReconnectAndIdleCustomizer(AmqpAppProperties properties) {
        return options -> {
            AmqpAppProperties.ReconnectProperties reconnect = properties.reconnect();

            // 設定 AMQP 1.0 心跳與閒置逾時，及早偵測防火牆或網路設備靜默切斷的半開連線（Half-Open TCP）
            options.idleTimeout(reconnect.idleTimeout().toMillis());

            // 依組態啟用或關閉 ProtonJ2 AMQPS（TLS）連線加密（跨 Broker 支援強制 TLS 埠 5671）
            options.sslEnabled(Boolean.TRUE.equals(properties.sslEnabled()));

            // 註冊 ProtonJ2 連線生命週期回呼，便於透過日誌即時觀測斷線與自動重連狀態
            options.connectedHandler((conn, event) ->
                    log.info("AMQP 1.0 connection established to {}:{}", event.host(), event.port()));
            options.interruptedHandler((conn, event) ->
                    log.warn("AMQP 1.0 connection interrupted; waiting for reconnect (cause={})",
                            event.failureCause() != null ? event.failureCause().getMessage() : "unknown"));
            options.reconnectedHandler((conn, event) ->
                    log.info("AMQP 1.0 connection re-established to {}:{}", event.host(), event.port()));
            options.disconnectedHandler((conn, event) ->
                    log.error("AMQP 1.0 connection permanently disconnected (cause={})",
                            event.failureCause() != null ? event.failureCause().getMessage() : "unknown"));

            // 依組態啟用或關閉 ProtonJ2 內建指數退避自動重連
            if (Boolean.TRUE.equals(reconnect.enabled())) {
                options.reconnectEnabled(true);
                options.reconnectOptions()
                        // ProtonJ2 ReconnectOptions 延遲參數型別為 int（毫秒），採 Math.toIntExact 防止溢位靜默截斷
                        .reconnectDelay(Math.toIntExact(reconnect.initialDelay().toMillis()))
                        .maxReconnectDelay(Math.toIntExact(reconnect.maxDelay().toMillis()))
                        .useReconnectBackOff(true)
                        .reconnectBackOffMultiplier(2.0d)
                        // -1 表示無上限重連，避免 Broker 維護重啟數分鐘後服務永久失聯
                        .maxReconnectAttempts(reconnect.maxAttempts());
            } else {
                options.reconnectEnabled(false);
            }
        };
    }

    /**
     * 註冊消費端重試模板（採用 Spring Framework 7 內建 {@link RetryTemplate}，無須額外引入 {@code spring-retry}）。
     *
     * <p>明確排除永久性領域例外、輸入參數錯誤、JSON 反序列化異常與顯式拒收例外，
     * 使此類錯誤 0 次重試立即快速失敗進入 DLQ，避免無效重試阻塞消費者執行緒與 Link Credits。</p>
     *
     * @param properties AMQP 模組聚合設定屬性（讀取 {@code app.amqp.retry.consumer-*}）
     * @return 消費端專用 {@link RetryTemplate}
     */
    @Bean("amqpConsumerRetryTemplate")
    public RetryTemplate amqpConsumerRetryTemplate(AmqpAppProperties properties) {
        AmqpAppProperties.RetryProperties retry = properties.retry();
        // 停用消費端重試時將 maxRetries 設為 0（僅執行首次，不進行任何重試）
        long maxRetries = Boolean.TRUE.equals(retry.consumerEnabled()) ? retry.consumerMaxRetries() : 0L;
        Duration delay = retry.consumerInitialDelay();

        RetryPolicy policy = RetryPolicy.builder()
                .maxRetries(maxRetries)
                .delay(delay)
                .multiplier(retry.consumerMultiplier())
                .maxDelay(retry.consumerMaxDelay())
                .jitter(resolveJitter(delay, CONSUMER_MAX_JITTER))
                // 永久性異常清單：重試無法改變結果，直接略過重試並交由外層轉為 AMQP 1.0 REJECTED
                .excludes(
                        IllegalArgumentException.class,
                        MessageConversionException.class,
                        InvalidAccountException.class,
                        AccountNotFoundException.class,
                        InvalidTransferException.class,
                        InvalidTransferStateException.class,
                        TransferNotFoundException.class,
                        AmqpRejectAndDontRequeueException.class
                )
                .build();

        RetryTemplate template = new RetryTemplate(policy);
        template.setRetryListener(loggingRetryListener("AMQP consumer"));
        return template;
    }

    /**
     * 註冊發送端重試模板（僅針對暫時性逾時與底層連線瞬斷重試）。
     *
     * <p>透過 {@link #isRetryablePublishException(Throwable)} 精準過濾可重試例外，
     * 確保 Broker 實質拒收（{@code REJECTED} / {@code MODIFIED}）或呼叫端參數錯誤不會重複送出。</p>
     *
     * @param properties AMQP 模組聚合設定屬性（讀取 {@code app.amqp.retry.producer-*}）
     * @return 發送端專用 {@link RetryTemplate}
     */
    @Bean("amqpProducerRetryTemplate")
    public RetryTemplate amqpProducerRetryTemplate(AmqpAppProperties properties) {
        AmqpAppProperties.RetryProperties retry = properties.retry();
        // 停用發送端重試時將 maxRetries 設為 0（採單次發送不重試）
        long maxRetries = Boolean.TRUE.equals(retry.producerEnabled()) ? retry.producerMaxRetries() : 0L;
        Duration delay = retry.producerInitialDelay();

        RetryPolicy policy = RetryPolicy.builder()
                .maxRetries(maxRetries)
                .delay(delay)
                .multiplier(retry.producerMultiplier())
                .maxDelay(retry.producerMaxDelay())
                .jitter(resolveJitter(delay, PRODUCER_MAX_JITTER))
                // 以 Predicate 細粒度判斷 MessagePublishException 的底層原因是否屬暫時性故障
                .predicate(AmqpResilienceConfiguration::isRetryablePublishException)
                .build();

        RetryTemplate template = new RetryTemplate(policy);
        template.setRetryListener(loggingRetryListener("AMQP producer"));
        return template;
    }

    /**
     * 建立消費端重試 AOP 攔截器（掛載於監聽容器之 {@code adviceChain}）。
     *
     * <p>所有透過 {@code @AmqpListener} 執行的入站訊息皆會經由本攔截器套用 {@code consumerRetryTemplate}；
     * 當重試次數耗盡或觸發不可重試例外時，統一拆解底層根因並轉拋 {@link AmqpRejectAndDontRequeueException}，
     * 強制容器回覆 Broker AMQP 1.0 {@code REJECTED}（絕不重投回原佇列，交由原生 DLX 轉入 DLQ）。</p>
     *
     * @param consumerRetryTemplate 消費端專用重試模板
     * @return 掛載於監聽器容器之 {@link MethodInterceptor}
     */
    @Bean("amqpConsumerRetryAdvice")
    public MethodInterceptor amqpConsumerRetryAdvice(
            @Qualifier("amqpConsumerRetryTemplate") RetryTemplate consumerRetryTemplate) {
        return invocation -> {
            Object[] arguments = invocation.getArguments();
            try {
                // 委派給 Spring 7 RetryTemplate 執行目標監聽器方法並按策略退避重試
                Object result = consumerRetryTemplate.execute(invocation::proceed);
                // 業務成功且 Delivery 尚未結算時，明確回覆 AMQP 1.0 ACCEPTED
                settleIfNeeded(arguments, AmqpAcknowledgment.Status.ACCEPT);
                return result;
            } catch (RetryException ex) {
                // 拆解 RetryException 取得實際業務或系統根因
                Throwable root = ex.getCause() != null ? ex.getCause() : ex;
                // 重試耗盡或命中不可重試例外：明確回覆 AMQP 1.0 REJECTED（不重投），確保 Broker 轉入原生 DLQ
                settleIfNeeded(arguments, AmqpAcknowledgment.Status.REJECT);
                // 若根因本身已是 AmqpRejectAndDontRequeueException（如 InboundEventDispatcher 拒收未知事件），直接原樣重拋避免重複包裝
                if (root instanceof AmqpRejectAndDontRequeueException rejectEx) {
                    throw rejectEx;
                }
                log.error("AMQP 1.0 consumer failed after {} retry attempt(s); rejecting message without requeue: {}",
                        ex.getRetryCount(), root.getMessage(), root);
                // 轉拋 AmqpRejectAndDontRequeueException 供容器層 ErrorHandler 記錄並維持消費者存活
                throw new AmqpRejectAndDontRequeueException(
                        "AMQP 1.0 consumer failed after " + ex.getRetryCount()
                                + " retry attempt(s); rejecting message without requeue",
                        root);
            }
        };
    }

    /**
     * 當監聽器關閉 {@code autoAccept} 且底層 {@link Delivery} 尚未完成結算時，明確送出 AMQP 1.0 Disposition。
     *
     * <p>搭配 {@code factory.setAutoAccept(false)} 使用：成功時回覆 {@code ACCEPT}，
     * 失敗時回覆 {@code REJECT}（觸發 RabbitMQ DLX 與 Artemis {@code DLQ}），避免 ProtonJ2 預先自動簽收導致訊息無法進入死信佇列。</p>
     *
     * @param arguments {@code onDelivery(Delivery, AmqpAcknowledgment)} 攔截點傳入之參數陣列
     * @param status    目標 AMQP 1.0 結算狀態（{@link AmqpAcknowledgment.Status#ACCEPT} 或 {@link AmqpAcknowledgment.Status#REJECT}）
     */
    private static void settleIfNeeded(Object[] arguments, AmqpAcknowledgment.Status status) {
        if (arguments == null) {
            return;
        }
        Delivery delivery = null;
        AmqpAcknowledgment acknowledgment = null;
        for (Object argument : arguments) {
            if (argument instanceof Delivery candidateDelivery) {
                delivery = candidateDelivery;
            } else if (argument instanceof AmqpAcknowledgment candidateAck) {
                acknowledgment = candidateAck;
            }
        }
        if (acknowledgment == null) {
            return;
        }
        if (delivery != null) {
            try {
                if (delivery.settled()) {
                    return;
                }
            } catch (ClientException ex) {
                log.debug("Unable to inspect AMQP 1.0 delivery settlement state; skipping manual settle", ex);
                return;
            }
        }
        acknowledgment.acknowledge(status);
    }

    /**
     * 覆寫預設 {@code amqpListenerContainerFactory}，在完整保留 Spring Boot 4.2 自動配置之餘，
     * 掛載消費端重試攔截器（{@code adviceChain}）與 Receiver Link 指數退避復原策略。
     *
     * <p>Bean 名稱固定為 {@code amqpListenerContainerFactory}，讓所有未指定 {@code containerFactory}
     * 的 {@code @AmqpListener} 皆自動享有統一的重試與連線復原能力。</p>
     *
     * @param connectionFactory       AMQP 1.0 連線工廠
     * @param configurer              Spring Boot 4.2 自動裝配設定器（負責套用 {@code spring.amqp.listener.*} 與 {@code MessageConverter}）
     * @param amqpConsumerRetryAdvice 消費端重試攔截器
     * @param properties              AMQP 模組聚合設定屬性
     * @return 具備重試與自動復原能力之 {@link MethodAmqpMessageListenerContainerFactory}
     */
    @Bean("amqpListenerContainerFactory")
    public MethodAmqpMessageListenerContainerFactory amqpListenerContainerFactory(
            AmqpConnectionFactory connectionFactory,
            AmqpMessageListenerContainerFactoryConfigurer configurer,
            @Qualifier("amqpConsumerRetryAdvice") MethodInterceptor amqpConsumerRetryAdvice,
            AmqpAppProperties properties) {
        MethodAmqpMessageListenerContainerFactory factory =
                new MethodAmqpMessageListenerContainerFactory(connectionFactory);
        // 1. 先套用 Spring Boot 預設設定器，完整保留 concurrency、initial-credits、default-requeue-rejected 與 Jackson 3 轉換器
        configurer.configure(factory);
        // 2. 強制關閉 ProtonJ2 預先自動簽收，交由 amqpConsumerRetryAdvice 於成功後明確 ACCEPT、失敗時明確 REJECT 進原生 DLQ
        factory.setAutoAccept(false);
        // 3. 掛載消費端 In-Memory Retry AOP 攔截器
        factory.setAdviceChain(amqpConsumerRetryAdvice);
        // 4. 註冊容器層 ErrorHandler：避免單筆訊息拒收（AmqpRejectAndDontRequeueException）時未捕獲例外導致 AmqpConsumer 執行緒永久終止（consumerCount 歸零）
        factory.setErrorHandler(error -> log.error(
                "AMQP 1.0 listener container handled delivery error (consumer stays active): {}",
                error.getMessage(), error));

        // 5. 設定容器層 Receiver Link 異常中斷後的指數退避復原策略（與 ProtonJ2 Connection 層重連互補）
        AmqpAppProperties.ReconnectProperties reconnect = properties.reconnect();
        ExponentialBackOff recoveryBackOff = new ExponentialBackOff(
                reconnect.initialDelay().toMillis(),
                2.0d);
        recoveryBackOff.setMaxInterval(reconnect.maxDelay().toMillis());
        factory.setRecoveryBackOff(recoveryBackOff);

        return factory;
    }

    /**
     * 判斷發送端例外是否屬於可安全重試的暫時性錯誤。
     *
     * <p>僅對包裝於 {@link MessagePublishException} 內、且底層原因非 Broker 實質拒收
     * （{@link AmqpClientNackReceivedException}）、非執行緒中斷（{@link InterruptedException}）
     * 且非參數錯誤（{@link IllegalArgumentException}）的異常回傳 {@code true}
     * （例如 Settlement 逾時 {@code TimeoutException} 或底層連線瞬斷）。</p>
     *
     * @param throwable 拋出之例外
     * @return 若為暫時性逾時或連線異常則回傳 {@code true}；否則回傳 {@code false}
     */
    static boolean isRetryablePublishException(Throwable throwable) {
        if (!(throwable instanceof MessagePublishException publishEx)) {
            return false;
        }
        Throwable cause = publishEx.getCause();
        // cause 為 null 代表同步收到 accepted=false；其餘三類皆屬不可透過重試解決之錯誤
        if (cause == null
                || cause instanceof AmqpClientNackReceivedException
                || cause instanceof InterruptedException
                || cause instanceof IllegalArgumentException) {
            return false;
        }
        return true;
    }

    /**
     * 依初始退避時間計算安全的隨機抖動（Jitter）區間。
     *
     * <p>當退避延遲小於或等於 {@code maxJitter}（例如測試環境設定 10ms 極短延遲）時回傳 {@link Duration#ZERO}，
     * 避免 Jitter 大於基礎延遲導致不合法或不可預期的等待區間。</p>
     *
     * @param delay     初始退避延遲時間
     * @param maxJitter 允許的最大隨機抖動上限
     * @return 實際套用之 Jitter 時間
     */
    private static Duration resolveJitter(Duration delay, Duration maxJitter) {
        if (delay == null || delay.isZero() || delay.isNegative()) {
            return Duration.ZERO;
        }
        return delay.compareTo(maxJitter) > 0 ? maxJitter : Duration.ZERO;
    }

    /**
     * 建立標準化重試過程日誌監聽器，用於觀測每次單次失敗與最終重試耗盡事件。
     *
     * @param role 元件角色名稱（例如 {@code "AMQP consumer"} 或 {@code "AMQP producer"}）
     * @return {@link RetryListener} 實例
     */
    private static RetryListener loggingRetryListener(String role) {
        return new RetryListener() {
            @Override
            public void onRetryFailure(RetryPolicy retryPolicy, Retryable<?> retryable, Throwable throwable) {
                log.warn("{} attempt failed (will retry if permitted by policy): {}",
                        role, throwable.getMessage());
            }

            @Override
            public void onRetryPolicyExhaustion(
                    RetryPolicy retryPolicy,
                    Retryable<?> retryable,
                    RetryException exception) {
                Throwable root = exception.getCause() != null ? exception.getCause() : exception;
                log.error("{} retry policy exhausted after {} retry attempt(s): {}",
                        role, exception.getRetryCount(), root.getMessage());
            }
        };
    }
}
