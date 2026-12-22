package com.example.amqp.presentation.listener.account;

import com.example.amqp.presentation.listener.shared.InboundEventDispatcher;
import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;
import org.springframework.amqp.client.annotation.AmqpListener;
import org.springframework.messaging.handler.annotation.Header;

/**
 * 使用者帳戶 SAGA AMQP 1.0 入站監聽器（Presentation Layer / Inbound Adapter）。
 *
 * <p>訂閱 {@value #QUEUE_ADDRESS}，持有僅限本佇列邊界之專屬 {@link InboundEventDispatcher}，
 * 依 {@code x-event-name} 分派至對應的 {@link AccountSagaEventHandler} 策略執行。</p>
 */
public class AccountSagaAmqpListener {

    /**
     * 預設帳戶 SAGA 監聽之 AMQP 1.0 佇列位址（可由 {@code app.amqp.listeners.account-saga} 依 Broker Profile 覆寫）。
     */
    public static final String QUEUE_ADDRESS = "/queues/account.saga.queue";

    private final InboundEventDispatcher dispatcher;

    /**
     * 建立使用者帳戶入站監聽器。
     *
     * @param dispatcher 帳戶 SAGA 專屬之入站事件分派器
     */
    public AccountSagaAmqpListener(InboundEventDispatcher dispatcher) {
        this.dispatcher = dispatcher;
    }

    /**
     * 接收帳戶佇列入站訊息並交由專屬 {@link InboundEventDispatcher} 分派執行。
     *
     * @param resource  入站事件載體
     * @param eventName AMQP 1.0 標頭 {@code x-event-name}
     */
    @AmqpListener(
            id = "accountSagaListener",
            addresses = "${app.amqp.listeners.account-saga:/queues/account.saga.queue}")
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
