package com.example.amqp.presentation.listener.account;

import com.example.amqp.presentation.listener.shared.InboundEventHandler;
import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;

import java.util.function.Consumer;

/**
 * 帳戶 SAGA 佇列專屬入站事件處理策略標記介面（Scoped Marker Strategy Interface）。
 *
 * <p>與 {@link AccountSagaAmqpListener} 內聚於 {@code presentation/listener/account/} 垂直切片內，
 * 確保 Spring 僅將屬於 {@code /queues/account.saga.queue} 的處理策略注入其專屬分派器。</p>
 */
public interface AccountSagaEventHandler extends InboundEventHandler {

    /**
     * 建立輕量宣告式帳戶 SAGA 處理策略。
     *
     * @param eventName 目標事件名稱
     * @param action    處理邏輯
     * @return {@link AccountSagaEventHandler} 實例
     */
    static AccountSagaEventHandler of(
            String eventName,
            Consumer<ReceiveInboundEventResource> action) {
        InboundEventHandler delegate = InboundEventHandler.of(eventName, action);
        return new AccountSagaEventHandler() {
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
