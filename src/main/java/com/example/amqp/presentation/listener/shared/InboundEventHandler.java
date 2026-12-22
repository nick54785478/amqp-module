package com.example.amqp.presentation.listener.shared;

import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;

import java.util.function.Consumer;

/**
 * AMQP 1.0 入站事件處理策略介面（Strategy Pattern，Presentation Layer 共用核心）。
 *
 * <p>配合 Scoped {@link InboundEventDispatcher} 使用：不同 SAGA 或多事件佇列應於各自的切片套件
 * 定義專屬標記子介面（例如 {@code account/AccountSagaEventHandler}、
 * {@code transfer/TransferSagaReplyEventHandler}）以實現編譯期邊界隔離。</p>
 */
public interface InboundEventHandler {

    /**
     * 此策略負責處理之事件名稱（對應 AMQP 標頭 {@code x-event-name}）。
     *
     * @return 事件名稱
     */
    String eventName();

    /**
     * 執行入站事件處理邏輯（透過防腐層 Assembler 轉為 Command 後呼叫對應 UseCase）。
     *
     * @param resource 入站事件載體
     */
    void handle(ReceiveInboundEventResource resource);

    /**
     * 建立通用的輕量宣告式入站事件處理策略。
     *
     * @param eventName 目標事件名稱
     * @param action    事件處理邏輯
     * @return {@link InboundEventHandler} 實例
     */
    static InboundEventHandler of(
            String eventName,
            Consumer<ReceiveInboundEventResource> action) {
        if (eventName == null || eventName.isBlank()) {
            throw new IllegalArgumentException("InboundEventHandler eventName must not be null or blank");
        }
        if (action == null) {
            throw new IllegalArgumentException("InboundEventHandler action must not be null");
        }
        String normalized = eventName.trim();
        return new InboundEventHandler() {
            @Override
            public String eventName() {
                return normalized;
            }

            @Override
            public void handle(ReceiveInboundEventResource resource) {
                action.accept(resource);
            }
        };
    }
}
