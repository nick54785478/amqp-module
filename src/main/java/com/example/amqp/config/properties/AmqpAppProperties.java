package com.example.amqp.config.properties;

import com.example.amqp.domain.shared.event.DomainEvent;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;

/**
 * AMQP 1.0 共用模組設定屬性聚合根（Configuration Layer）。
 *
 * <p>集中聚合 {@code app.amqp.*} 所有自訂組態，供出站發信機、領域事件組裝器、監聽器位址、
 * 重試策略、TLS 加密與連線重連客製化器統一注入使用：</p>
 * <ul>
 *   <li>{@code destination}：預設 AMQP 1.0 目標位址（例如 RabbitMQ 4.x 的 {@code /queues/demo.message.queue}）。</li>
 *   <li>{@code sendTimeout}：等待 Broker 完成 AMQP 1.0 Settlement 確認的逾時時間（預設 10 秒）。</li>
 *   <li>{@code durable}：預設是否標記為持久化訊息（預設 {@code true}）。</li>
 *   <li>{@code sslEnabled}：是否啟用 ProtonJ2 AMQPS（TLS）連線加密（預設 {@code false}）。</li>
 *   <li>{@code listeners}：各入站監聽器訂閱之 AMQP 1.0 位址設定（{@code app.amqp.listeners.*}）。</li>
 *   <li>{@code domainEvents}：領域事件出站路由表與優先級覆寫設定（{@code app.amqp.domain-events.*}）。</li>
 *   <li>{@code retry}：消費端與發送端應用層退避重試設定（{@code app.amqp.retry.*}）。</li>
 *   <li>{@code reconnect}：ProtonJ2 底層心跳逾時與斷線重連設定（{@code app.amqp.reconnect.*}）。</li>
 * </ul>
 *
 * @param destination  預設 AMQP 1.0 目標位址
 * @param sendTimeout  等待 Broker 完成 AMQP 1.0 Settlement 確認的逾時時間
 * @param durable      預設是否標記為持久化訊息
 * @param sslEnabled   是否啟用 AMQPS（TLS）加密連線
 * @param listeners    各入站監聽器訂閱位址設定聚合
 * @param domainEvents 領域事件出站路由與優先級設定聚合
 * @param retry        消費端與發送端重試策略設定聚合
 * @param reconnect    底層 ProtonJ2 連線心跳與斷線重連設定聚合
 */
@ConfigurationProperties(prefix = "app.amqp")
public record AmqpAppProperties(
        String destination,
        Duration sendTimeout,
        Boolean durable,
        Boolean sslEnabled,
        ListenersProperties listeners,
        DomainEventProperties domainEvents,
        RetryProperties retry,
        ReconnectProperties reconnect
) {

    /**
     * 預設發送確認逾時時間。
     */
    public static final Duration DEFAULT_SEND_TIMEOUT = Duration.ofSeconds(10);

    /**
     * 套用選填設定的安全預設值。
     */
    public AmqpAppProperties {
        if (sendTimeout == null) {
            sendTimeout = DEFAULT_SEND_TIMEOUT;
        }
        if (durable == null) {
            durable = Boolean.TRUE;
        }
        if (sslEnabled == null) {
            sslEnabled = Boolean.FALSE;
        }
        if (listeners == null) {
            listeners = ListenersProperties.defaults();
        }
        if (domainEvents == null) {
            domainEvents = DomainEventProperties.empty();
        }
        if (retry == null) {
            retry = RetryProperties.defaults();
        }
        if (reconnect == null) {
            reconnect = ReconnectProperties.defaults();
        }
    }

    /**
     * 僅指定預設目標位址的便利工廠方法，其餘屬性採用預設值。
     *
     * @param destination 預設 AMQP 1.0 目標位址
     * @return {@link AmqpAppProperties} 實例
     */
    public static AmqpAppProperties ofDestination(String destination) {
        return new AmqpAppProperties(
                destination,
                DEFAULT_SEND_TIMEOUT,
                Boolean.TRUE,
                Boolean.FALSE,
                ListenersProperties.defaults(),
                DomainEventProperties.empty(),
                RetryProperties.defaults(),
                ReconnectProperties.defaults());
    }

    /**
     * 指定基礎連線與傳輸參數的便利工廠方法，其餘子設定採用預設值。
     *
     * @param destination 預設 AMQP 1.0 目標位址
     * @param sendTimeout 發送確認逾時時間
     * @param durable     是否預設持久化
     * @return {@link AmqpAppProperties} 實例
     */
    public static AmqpAppProperties of(String destination, Duration sendTimeout, Boolean durable) {
        return new AmqpAppProperties(
                destination,
                sendTimeout,
                durable,
                Boolean.FALSE,
                ListenersProperties.defaults(),
                DomainEventProperties.empty(),
                RetryProperties.defaults(),
                ReconnectProperties.defaults());
    }

    /**
     * 入站監聽器訂閱位址設定聚合（{@code app.amqp.listeners.*}）。
     *
     * <p>將各 {@code @AmqpListener} 訂閱位址外部化，使同一份 Java 程式碼可透過切換 Spring Profile
     * （例如 {@code rabbitmq} vs. {@code artemis}）直接對應不同 Broker 的位址命名格式。</p>
     *
     * @param accountSaga       帳戶 SAGA 監聽器訂閱位址（預設 {@code /queues/account.saga.queue}）
     * @param transferSagaReply 轉帳 SAGA 回覆監聽器訂閱位址（預設 {@code /queues/transfer.saga.reply.queue}）
     */
    public record ListenersProperties(
            String accountSaga,
            String transferSagaReply
    ) {

        /**
         * 預設帳戶 SAGA 佇列位址（RabbitMQ 4.x 格式）。
         */
        public static final String DEFAULT_ACCOUNT_SAGA = "/queues/account.saga.queue";

        /**
         * 預設轉帳 SAGA 回覆佇列位址（RabbitMQ 4.x 格式）。
         */
        public static final String DEFAULT_TRANSFER_SAGA_REPLY = "/queues/transfer.saga.reply.queue";

        /**
         * 套用未設定時之安全預設位址。
         */
        public ListenersProperties {
            if (accountSaga == null || accountSaga.isBlank()) {
                accountSaga = DEFAULT_ACCOUNT_SAGA;
            } else {
                accountSaga = accountSaga.trim();
            }
            if (transferSagaReply == null || transferSagaReply.isBlank()) {
                transferSagaReply = DEFAULT_TRANSFER_SAGA_REPLY;
            } else {
                transferSagaReply = transferSagaReply.trim();
            }
        }

        /**
         * 建立預設的監聽器訂閱位址設定。
         *
         * @return 預設 {@link ListenersProperties}
         */
        public static ListenersProperties defaults() {
            return new ListenersProperties(DEFAULT_ACCOUNT_SAGA, DEFAULT_TRANSFER_SAGA_REPLY);
        }
    }

    /**
     * 領域事件（{@link DomainEvent}）出站路由與優先級設定聚合（{@code app.amqp.domain-events.*}）。
     *
     * <p>查詢時自動對事件鍵名進行正規化（忽略大小寫、連字號與底線），
     * 讓 YAML 駝峰寫法（如 {@code TransferRequestedEvent}）、短橫線寫法或環境變數覆寫皆能一致匹配。</p>
     *
     * @param routes     事件名稱至 AMQP 1.0 目標位址之映射表
     * @param priorities 事件名稱至 AMQP 1.0 優先級（0–9）之覆寫映射表
     */
    public record DomainEventProperties(
            Map<String, String> routes,
            Map<String, Integer> priorities
    ) {

        private static final int MIN_AMQP_PRIORITY = 0;
        private static final int MAX_AMQP_PRIORITY = 9;

        /**
         * 確保映射表為不可變安全拷貝並驗證優先級數值範圍。
         */
        public DomainEventProperties {
            routes = (routes == null) ? Map.of() : Map.copyOf(routes);
            if (priorities == null) {
                priorities = Map.of();
            } else {
                for (Map.Entry<String, Integer> entry : priorities.entrySet()) {
                    Integer value = entry.getValue();
                    if (value == null || value < MIN_AMQP_PRIORITY || value > MAX_AMQP_PRIORITY) {
                        throw new IllegalArgumentException(
                                "Invalid AMQP priority for event '" + entry.getKey() + "': " + value
                                        + " (must be between 0 and 9)");
                    }
                }
                priorities = Map.copyOf(priorities);
            }
        }

        /**
         * 建立空白的領域事件設定實例。
         *
         * @return 空白 {@link DomainEventProperties}
         */
        public static DomainEventProperties empty() {
            return new DomainEventProperties(Map.of(), Map.of());
        }

        /**
         * 依領域事件型別查詢對應之 AMQP 1.0 目標位址。
         *
         * @param eventType 領域事件類別
         * @return 對應之目標位址（若未設定則為空）
         */
        public Optional<String> resolveRoute(Class<? extends DomainEvent> eventType) {
            if (eventType == null) {
                return Optional.empty();
            }
            return resolveRoute(eventType.getSimpleName());
        }

        /**
         * 依領域事件名稱查詢對應之 AMQP 1.0 目標位址（不區分大小寫、連字號與底線）。
         *
         * @param eventName 領域事件名稱（例如 {@code TransferRequestedEvent}）
         * @return 對應之目標位址（若未設定或空白則為空）
         */
        public Optional<String> resolveRoute(String eventName) {
            if (eventName == null || eventName.isBlank()) {
                return Optional.empty();
            }
            String direct = routes.get(eventName);
            if (direct != null && !direct.isBlank()) {
                return Optional.of(direct.trim());
            }
            String normalizedTarget = normalizeKey(eventName);
            for (Map.Entry<String, String> entry : routes.entrySet()) {
                if (normalizeKey(entry.getKey()).equals(normalizedTarget)
                        && entry.getValue() != null
                        && !entry.getValue().isBlank()) {
                    return Optional.of(entry.getValue().trim());
                }
            }
            return Optional.empty();
        }

        /**
         * 依領域事件型別查詢 AMQP 1.0 優先級，未設定時回退至預設值。
         *
         * @param eventType       領域事件類別
         * @param defaultPriority 未配置時採用的預設優先級
         * @return 解析後之 AMQP 1.0 優先級
         */
        public int resolvePriority(Class<? extends DomainEvent> eventType, int defaultPriority) {
            if (eventType == null) {
                return defaultPriority;
            }
            return resolvePriority(eventType.getSimpleName(), defaultPriority);
        }

        /**
         * 依領域事件名稱查詢 AMQP 1.0 優先級，未設定時回退至預設值。
         *
         * @param eventName       領域事件名稱
         * @param defaultPriority 未配置時採用的預設優先級
         * @return 解析後之 AMQP 1.0 優先級
         */
        public int resolvePriority(String eventName, int defaultPriority) {
            if (eventName == null || eventName.isBlank()) {
                return defaultPriority;
            }
            Integer direct = priorities.get(eventName);
            if (direct != null) {
                return direct;
            }
            String normalizedTarget = normalizeKey(eventName);
            for (Map.Entry<String, Integer> entry : priorities.entrySet()) {
                if (normalizeKey(entry.getKey()).equals(normalizedTarget)) {
                    return entry.getValue();
                }
            }
            return defaultPriority;
        }

        /**
         * 取得以正規化鍵名（保留原始設定值）整理後的不可變路由檢視，便於除錯或啟動時診斷。
         *
         * @return 不可變路由映射表
         */
        public Map<String, String> normalizedRoutes() {
            Map<String, String> result = new LinkedHashMap<>();
            for (Map.Entry<String, String> entry : routes.entrySet()) {
                result.put(normalizeKey(entry.getKey()), entry.getValue());
            }
            return Map.copyOf(result);
        }

        private static String normalizeKey(String key) {
            return key.replace("-", "")
                    .replace("_", "")
                    .trim()
                    .toLowerCase(Locale.ROOT);
        }
    }

    /**
     * 應用層 In-Memory 退避重試設定聚合（{@code app.amqp.retry.*}）。
     *
     * @param consumerEnabled      是否啟用消費端重試（預設 {@code true}）
     * @param consumerMaxRetries   消費端最大重試次數（不含首次執行，預設 {@code 3}）
     * @param consumerInitialDelay 消費端初始退避間隔（預設 {@code 500ms}）
     * @param consumerMultiplier   消費端退避倍數（預設 {@code 2.0}）
     * @param consumerMaxDelay     消費端單次最大退避間隔（預設 {@code 5s}）
     * @param producerEnabled      是否啟用發送端暫時性錯誤重試（預設 {@code true}）
     * @param producerMaxRetries   發送端最大重試次數（不含首次執行，預設 {@code 2}）
     * @param producerInitialDelay 發送端初始退避間隔（預設 {@code 300ms}）
     * @param producerMultiplier   發送端退避倍數（預設 {@code 2.0}）
     * @param producerMaxDelay     發送端單次最大退避間隔（預設 {@code 2s}）
     */
    public record RetryProperties(
            Boolean consumerEnabled,
            Integer consumerMaxRetries,
            Duration consumerInitialDelay,
            Double consumerMultiplier,
            Duration consumerMaxDelay,
            Boolean producerEnabled,
            Integer producerMaxRetries,
            Duration producerInitialDelay,
            Double producerMultiplier,
            Duration producerMaxDelay
    ) {

        /**
         * 套用安全預設值並檢查數值邊界。
         */
        public RetryProperties {
            if (consumerEnabled == null) {
                consumerEnabled = Boolean.TRUE;
            }
            if (consumerMaxRetries == null) {
                consumerMaxRetries = 3;
            }
            if (consumerInitialDelay == null) {
                consumerInitialDelay = Duration.ofMillis(500);
            }
            if (consumerMultiplier == null) {
                consumerMultiplier = 2.0d;
            }
            if (consumerMaxDelay == null) {
                consumerMaxDelay = Duration.ofSeconds(5);
            }
            if (producerEnabled == null) {
                producerEnabled = Boolean.TRUE;
            }
            if (producerMaxRetries == null) {
                producerMaxRetries = 2;
            }
            if (producerInitialDelay == null) {
                producerInitialDelay = Duration.ofMillis(300);
            }
            if (producerMultiplier == null) {
                producerMultiplier = 2.0d;
            }
            if (producerMaxDelay == null) {
                producerMaxDelay = Duration.ofSeconds(2);
            }
            if (consumerMaxRetries < 0 || producerMaxRetries < 0) {
                throw new IllegalArgumentException("AMQP maxRetries must not be negative");
            }
            if (consumerMultiplier < 1.0d || producerMultiplier < 1.0d) {
                throw new IllegalArgumentException("AMQP retry multiplier must be >= 1.0");
            }
        }

        /**
         * 建立預設的消費端與發送端重試設定。
         *
         * @return 預設 {@link RetryProperties}
         */
        public static RetryProperties defaults() {
            return new RetryProperties(
                    Boolean.TRUE, 3, Duration.ofMillis(500), 2.0d, Duration.ofSeconds(5),
                    Boolean.TRUE, 2, Duration.ofMillis(300), 2.0d, Duration.ofSeconds(2));
        }
    }

    /**
     * Apache Qpid ProtonJ2 連線心跳逾時與自動斷線重連設定聚合（{@code app.amqp.reconnect.*}）。
     *
     * @param enabled      是否啟用 ProtonJ2 自動重連（預設 {@code true}）
     * @param idleTimeout  AMQP 1.0 心跳與閒置逾時（預設 {@code 60s}）
     * @param initialDelay 初始重連等待時間（預設 {@code 1s}）
     * @param maxDelay     單次最大重連等待時間（預設 {@code 30s}）
     * @param maxAttempts  最大重連次數（{@code -1} 表示無上限持續重連，預設 {@code -1}）
     */
    public record ReconnectProperties(
            Boolean enabled,
            Duration idleTimeout,
            Duration initialDelay,
            Duration maxDelay,
            Integer maxAttempts
    ) {

        /**
         * 套用安全預設值並驗證基本邊界。
         */
        public ReconnectProperties {
            if (enabled == null) {
                enabled = Boolean.TRUE;
            }
            if (idleTimeout == null) {
                idleTimeout = Duration.ofSeconds(60);
            }
            if (initialDelay == null) {
                initialDelay = Duration.ofSeconds(1);
            }
            if (maxDelay == null) {
                maxDelay = Duration.ofSeconds(30);
            }
            if (maxAttempts == null) {
                maxAttempts = -1;
            }
            if (maxAttempts < -1) {
                throw new IllegalArgumentException("AMQP reconnect maxAttempts must be >= -1");
            }
        }

        /**
         * 建立預設的連線心跳與斷線重連設定。
         *
         * @return 預設 {@link ReconnectProperties}
         */
        public static ReconnectProperties defaults() {
            return new ReconnectProperties(
                    Boolean.TRUE,
                    Duration.ofSeconds(60),
                    Duration.ofSeconds(1),
                    Duration.ofSeconds(30),
                    -1);
        }
    }
}
