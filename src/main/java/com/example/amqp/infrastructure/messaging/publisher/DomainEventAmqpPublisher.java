package com.example.amqp.infrastructure.messaging.publisher;

import com.example.amqp.domain.shared.event.DomainEvent;
import com.example.amqp.infrastructure.messaging.assembler.DomainEventAssembler;
import com.example.amqp.infrastructure.messaging.contract.payload.AmqpOutboundMessage;
import com.example.amqp.infrastructure.messaging.producer.AmqpMessageProducer;
import com.example.amqp.infrastructure.messaging.recorder.EventLogRecorder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.List;

/**
 * 領域事件 AMQP 1.0 交易後發布橋接器（Infrastructure Messaging Publisher）。
 *
 * <p>介於各 Aggregate 的 {@code RepositoryAdapter} 與底層 {@link AmqpMessageProducer} 之間，
 * 負責串接出站領域事件的「交易內提前驗證組裝 → 交易提交後非同步落表與 AMQP 派送」管線：</p>
 * <ol>
 *   <li>透過 {@link DomainEventAssembler} 將純 Java {@link DomainEvent} 轉換為標準化出站封裝（解析路由與優先級）。</li>
 *   <li>透過 {@link TransactionSynchronization#afterCommit()} 延遲至資料庫交易確定 Commit 成功後才動作，
 *       防止交易 Rollback 卻留下幽靈事件歷程或發出幽靈 AMQP 訊息。</li>
 *   <li>交易提交後先非同步觸發 {@link EventLogRecorder#recordAll}（交由單執行緒 FIFO 執行緒池於背景獨立交易寫入
 *       {@code event_logs}，完全不阻塞主流程），再依序透過 {@link AmqpMessageProducer} 派送至 Broker；
 *       若無活躍交易則立即執行非同步記錄與派送。</li>
 * </ol>
 */
@Slf4j
public class DomainEventAmqpPublisher {

    /**
     * 統一領域事件出站組裝器（依外部組態解析各事件對應之 AMQP 1.0 路由位址與優先級）。
     */
    private final DomainEventAssembler domainEventAssembler;

    /**
     * 系統唯一的 AMQP 1.0 出站發信機（封裝 {@code AmqpClient} 與發送端重試保護）。
     */
    private final AmqpMessageProducer producer;

    /**
     * 非同步領域事件歷程自動記錄器（透過 {@code @Async} AOP 代理於背景獨立交易落表；可為 {@code null} 以停用記錄）。
     */
    private final EventLogRecorder eventLogRecorder;

    /**
     * 建立領域事件交易後發布橋接器。
     *
     * @param domainEventAssembler 統一領域事件出站組裝器
     * @param producer             系統唯一的 AMQP 1.0 出站發信機
     * @param eventLogRecorder     非同步領域事件歷程表自動記錄器（可為 {@code null} 以停用記錄）
     */
    public DomainEventAmqpPublisher(
            DomainEventAssembler domainEventAssembler,
            AmqpMessageProducer producer,
            EventLogRecorder eventLogRecorder) {
        this.domainEventAssembler = domainEventAssembler;
        this.producer = producer;
        this.eventLogRecorder = eventLogRecorder;
    }

    /**
     * 將領域事件清單組裝為 AMQP 1.0 出站訊息，並排程於資料庫交易提交後非同步寫入 {@code event_logs}
     * 歷程表及透過 {@link AmqpMessageProducer} 派送至 Broker。
     *
     * @param events 待發布之領域事件清單（為 {@code null} 或空清單時直接略過）
     */
    public void publishAfterCommit(List<? extends DomainEvent> events) {
        if (events == null || events.isEmpty()) {
            return;
        }

        // 1. 先行將所有純 Java DomainEvent 組裝為含路由、優先級與追蹤標頭的出站封裝（路由缺失時於交易內提早失敗回滾）
        List<AmqpOutboundMessage> outboundMessages = events.stream()
                .map(domainEventAssembler::toOutboundMessage)
                .toList();

        // 2. 若處於 Spring 宣告式交易中，掛載 AFTER_COMMIT 回呼，確保僅於業務交易真正提交後才記錄歷程並派送訊息
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    recordAsync(outboundMessages);
                    dispatchAll(outboundMessages);
                }
            });
            log.debug("Registered {} domain event(s) for AFTER_COMMIT async event-log recording and AMQP 1.0 dispatch",
                    outboundMessages.size());
        } else {
            // 無活躍資料庫交易（例如非交易呼叫或單元測試）時立即非同步記錄並派送
            recordAsync(outboundMessages);
            dispatchAll(outboundMessages);
        }
    }

    /**
     * 觸發背景非同步事件歷程寫入（先於 AMQP 派送提交至 FIFO 佇列，即使 Broker 瞬斷仍保留本地事件軌跡）。
     *
     * @param messages 已組裝完成之出站訊息封裝清單
     */
    private void recordAsync(List<AmqpOutboundMessage> messages) {
        if (eventLogRecorder != null) {
            eventLogRecorder.recordAll(messages);
        }
    }

    /**
     * 依事件產生順序逐筆呼叫底層 {@link AmqpMessageProducer} 發送至 AMQP 1.0 Broker。
     *
     * @param messages 已組裝完成之出站訊息封裝清單
     */
    private void dispatchAll(List<AmqpOutboundMessage> messages) {
        for (AmqpOutboundMessage message : messages) {
            producer.send(message);
        }
    }
}
