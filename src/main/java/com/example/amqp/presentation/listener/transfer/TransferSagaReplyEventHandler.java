package com.example.amqp.presentation.listener.transfer;

import com.example.amqp.presentation.listener.shared.InboundEventHandler;
import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;

import java.util.function.Consumer;

/**
 * 轉帳 SAGA 回覆佇列專屬入站事件處理策略標記介面（Scoped Marker Strategy Interface）。
 *
 * <p>與 {@link TransferSagaReplyAmqpListener} 內聚於 {@code presentation/listener/transfer/} 垂直切片內，
 * 確保 Spring 僅將屬於 {@code /queues/transfer.saga.reply.queue} 的回覆策略注入其專屬分派器。</p>
 */
public interface TransferSagaReplyEventHandler extends InboundEventHandler {

    /**
     * 建立輕量宣告式轉帳 SAGA 回覆處理策略。
     *
     * @param eventName 目標事件名稱
     * @param action    處理邏輯
     * @return {@link TransferSagaReplyEventHandler} 實例
     */
    static TransferSagaReplyEventHandler of(
            String eventName,
            Consumer<ReceiveInboundEventResource> action) {
        InboundEventHandler delegate = InboundEventHandler.of(eventName, action);
        return new TransferSagaReplyEventHandler() {
            @Override
            public String eventName() {
                return delegate.eventName();
            }

            @Override
            public void handle(ReceiveInboundEventResource resource) {
                delegate.handle(resource);
            }
        };
    }
}
