package com.example.amqp.infrastructure.messaging.recorder;

import com.example.amqp.infrastructure.messaging.contract.constant.AmqpMessageHeaders;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpMessagePayload;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpOutboundMessage;
import com.example.amqp.infrastructure.messaging.publisher.DomainEventAmqpPublisher;
import com.example.amqp.infrastructure.persistence.eventlog.entity.EventLogEntity;
import com.example.amqp.infrastructure.persistence.eventlog.repository.EventLogJpaRepository;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Async;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;

/**
 * 出站領域事件歷程非同步自動記錄器（Infrastructure Messaging Recorder）。
 *
 * <p>透過 Spring AOP（{@link Async @Async("eventLogTaskExecutor")} 與
 * {@link Transactional @Transactional(propagation = Propagation.REQUIRES_NEW)}）將事件稽核寫入
 * 與主業務交易及主執行緒完全解耦：</p>
 * <ul>
 *   <li>由 {@link DomainEventAmqpPublisher} 僅於主交易 {@code AFTER_COMMIT} 後觸發，確保主交易回滾時零幽靈紀錄。</li>
 *   <li>委派至單執行緒 FIFO 執行緒池（{@code event-log-*}）背景獨立交易寫入 {@code event_logs}，
 *       既不拖慢主鏈路延遲，亦確保 {@code sequenceNo} 維持嚴格因果順序。</li>
 *   <li>寫入過程任何例外皆於背景攔截並輸出 {@code ERROR} 日誌，絕不影響業務回應或 AMQP 1.0 派送。</li>
 * </ul>
 */
@Slf4j
public class EventLogRecorder {

    /**
     * 事件歷程 JPA 儲存庫。
     */
    private final EventLogJpaRepository eventLogJpaRepository;

    /**
     * Jackson 3 JSON 序列化器（用於將領域事件本體序列化為 JSON 字串）。
     */
    private final JsonMapper jsonMapper;

    /**
     * 建立出站領域事件歷程非同步自動記錄器。
     *
     * @param eventLogJpaRepository 事件歷程 JPA 儲存庫
     * @param jsonMapper            Jackson 3 JSON 序列化器
     */
    public EventLogRecorder(
            EventLogJpaRepository eventLogJpaRepository,
            JsonMapper jsonMapper) {
        this.eventLogJpaRepository = eventLogJpaRepository;
        this.jsonMapper = jsonMapper;
    }

    /**
     * 非同步於背景獨立交易中將出站領域事件清單持久化至 {@code event_logs} 資料表。
     *
     * <p>本方法由 Spring AOP 代理於 {@code eventLogTaskExecutor} 單執行緒池中執行；
     * 失敗時僅記錄錯誤日誌而不向外拋出，確保稽核日誌故障不反向拖垮主業務流程。</p>
     *
     * @param outboundMessages 已於主交易提交確認、準備紀錄之出站封裝清單
     */
    @Async("eventLogTaskExecutor")
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordAll(List<AmqpOutboundMessage> outboundMessages) {
        if (outboundMessages == null || outboundMessages.isEmpty()) {
            return;
        }
        try {
            Instant recordedAt = Instant.now();
            for (AmqpOutboundMessage outbound : outboundMessages) {
                AmqpMessagePayload body = outbound.body();
                String eventName = String.valueOf(
                        outbound.headers().getOrDefault(AmqpMessageHeaders.EVENT_NAME, "UnknownDomainEvent"));

                EventLogEntity entity = EventLogEntity.record(
                        body.id(),
                        body.correlationId(),
                        body.targetId(),
                        eventName,
                        outbound.destination(),
                        body.priority(),
                        serializePayload(body.payload()),
                        body.createdAt(),
                        recordedAt
                );

                eventLogJpaRepository.save(entity);
                log.debug("Recorded event log asynchronously on thread={} correlationId={} eventName={} priority={} destination={}",
                        Thread.currentThread().getName(),
                        entity.getCorrelationId(),
                        entity.getEventName(),
                        entity.getPriority(),
                        entity.getDestination());
            }
        } catch (Exception ex) {
            log.error("Failed to asynchronously record {} event log(s): {}",
                    outboundMessages.size(), ex.getMessage(), ex);
        }
    }

    /**
     * 將事件酬載物件序列化為 JSON 字串供寫入 {@code event_logs.payload}。
     *
     * @param payload 事件業務酬載物件（可為 {@code null}）
     * @return JSON 字串；若輸入為 {@code null} 則回傳 {@code "{}"}
     */
    private String serializePayload(Object payload) {
        if (payload == null) {
            return "{}";
        }
        return jsonMapper.writeValueAsString(payload);
    }
}
