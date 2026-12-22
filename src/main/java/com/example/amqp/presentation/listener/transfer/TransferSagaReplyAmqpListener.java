package com.example.amqp.presentation.listener.transfer;

import com.example.amqp.presentation.listener.shared.InboundEventDispatcher;
import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;
import org.springframework.amqp.client.annotation.AmqpListener;
import org.springframework.messaging.handler.annotation.Header;

/**
 * 轉帳 SAGA 回覆 AMQP 1.0 入站監聽器（Presentation Layer / Inbound Adapter）。
 *
 * <p>訂閱 {@value #QUEUE_ADDRESS}，持有僅限本轉帳 SAGA 邊界之專屬 {@link InboundEventDispatcher}，
 * 依 {@code x-event-name} 分派至對應的 {@link TransferSagaReplyEventHandler} 策略執行。</p>
 */
public class TransferSagaReplyAmqpListener {

    /**
     * 預設轉帳 SAGA 回覆監聽之 AMQP 1.0 佇列位址（可由 {@code app.amqp.listeners.transfer-saga-reply} 依 Broker Profile 覆寫）。
     */
    public static final String QUEUE_ADDRESS = "/queues/transfer.saga.reply.queue";

    private final InboundEventDispatcher dispatcher;

    /**
     * 建立轉帳回覆入站監聽器。
     *
     * @param dispatcher 轉帳 SAGA 專屬之入站事件分派器
     */
    public TransferSagaReplyAmqpListener(InboundEventDispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    /**
     * 接收轉帳回覆佇列入站訊息並交由專屬 {@link InboundEventDispatcher} 分派執行。
     *
     * @param resource  入站事件載體
     * @param eventName AMQP 1.0 標頭 {@code x-event-name}
     */
    @AmqpListener(
            id = "transferSagaReplyListener",
            addresses = "${app.amqp.listeners.transfer-saga-reply:/queues/transfer.saga.reply.queue}")
    public void onMessage(
            ReceiveInboundEventResource resource,
            @Header(name = "x-event-name", required = false) String eventName) {
        dispatcher.dispatch(eventName, resource);
    }

    /**
     * 取得本監聽器所屬之專屬分派器（供測試與診斷檢視已註冊之邊界事件）。
     *
     * @return 專屬 {@link InboundEventDispatcher}
     */
    public InboundEventDispatcher dispatcher() {
        return dispatcher;
    }
}
