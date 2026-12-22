package com.example.amqp.infrastructure.messaging.assembler;

import com.example.amqp.config.properties.AmqpAppProperties;
import com.example.amqp.domain.shared.event.DomainEvent;
import com.example.amqp.infrastructure.messaging.contract.constant.AmqpMessageHeaders;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpMessagePayload;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpOutboundMessage;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 統一領域事件出站組裝器（Unified Outbound Assembler for {@link DomainEvent}）。
 *
 * <p>集中服務所有 Aggregate 的 {@link DomainEvent} 路徑，透過 {@link AmqpAppProperties#domainEvents()}
 * 從外部組態（{@code application.yml} 的 {@code app.amqp.domain-events.*}）動態解析事件路由位址與
 * 優先級，完全解除與具體領域事件類別的硬編碼耦合（符合開放封閉原則 OCP）。</p>
 */
public class DomainEventAssembler {

    private final AmqpAppProperties.DomainEventProperties domainEventProperties;

    /**
     * 建立統一領域事件出站組裝器。
     *
     * @param amqpAppProperties AMQP 模組聚合設定屬性
     */
    public DomainEventAssembler(AmqpAppProperties amqpAppProperties) {
        if (amqpAppProperties == null) {
            throw new IllegalArgumentException("AmqpAppProperties must not be null");
        }
        this.domainEventProperties = amqpAppProperties.domainEvents();
    }

    /**
     * 將任意 {@link DomainEvent} 轉換為底層 {@link AmqpOutboundMessage}。
     *
     * @param event 領域事件（不可為 {@code null}）
     * @return 標準化的 AMQP 1.0 出站發送封裝
     * @throws IllegalArgumentException 當事件為 {@code null} 或未於 {@code app.amqp.domain-events.routes} 註冊對應路由位址時拋出
     */
    public AmqpOutboundMessage toOutboundMessage(DomainEvent event) {
        if (event == null) {
            throw new IllegalArgumentException("DomainEvent must not be null");
        }
        String eventName = event.getClass().getSimpleName();
        String destination = domainEventProperties.resolveRoute(eventName)
                .orElseThrow(() -> new IllegalArgumentException(
                        "No AMQP destination route configured under 'app.amqp.domain-events.routes' for DomainEvent: "
                                + eventName));
        int priority = domainEventProperties.resolvePriority(eventName, AmqpMessagePayload.DEFAULT_PRIORITY);

        String correlationId = event.correlationId();
        AmqpMessagePayload body = new AmqpMessagePayload(
                event.eventId(),
                event.aggregateId(),
                priority,
                AmqpMessagePayload.DEFAULT_SCHEMA_VERSION,
                correlationId,
                event,
                event.occurredAt()
        );

        Map<String, Object> headers = new LinkedHashMap<>();
        headers.put(AmqpMessageHeaders.EVENT_NAME, eventName);
        if (correlationId != null && !correlationId.equals(event.eventId())) {
            headers.put(AmqpMessageHeaders.SAGA_ID, correlationId);
        }

        return new AmqpOutboundMessage(
                destination,
                body,
                Map.copyOf(headers),
                Boolean.TRUE
        );
    }
}
