package com.example.amqp.presentation.listener.shared;

import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Scoped 入站事件策略工廠 {@link InboundEventDispatcher} 單元測試。
 */
class InboundEventDispatcherTest {

    private static final String ACCOUNT_QUEUE = "/queues/account.saga.queue";
    private static final String TRANSFER_REPLY_QUEUE = "/queues/transfer.saga.reply.queue";

    /**
     * Feature: 各 SAGA 邊界持有獨立的 Scoped InboundEventDispatcher
     *   Scenario: 兩個獨立邊界的分派器各自管理專屬事件集合，互不汙染且可同時消費同名事件
     *     Given accountDispatcher 與 transferDispatcher 各自建立並註冊專屬事件策略
     *     When 分別分派屬於各自邊界的事件，並嘗試向 transferDispatcher 投遞僅註冊於 accountDispatcher 的事件
     *     Then 兩邊界應各自觸發專屬策略，且跨邊界事件應被立即拒收
     */
    @Test
    void scopedDispatchersIsolateHandlersPerSagaBoundary() {
        List<String> executed = new ArrayList<>();
        InboundEventDispatcher accountDispatcher = new InboundEventDispatcher(
                ACCOUNT_QUEUE,
                List.of(
                        InboundEventHandler.of("TransferRequestedEvent", r -> executed.add("account:requested:" + r.id())),
                        InboundEventHandler.of("SharedEvent", r -> executed.add("account:shared:" + r.id()))
                )
        );
        InboundEventDispatcher transferDispatcher = new InboundEventDispatcher(
                TRANSFER_REPLY_QUEUE,
                List.of(
                        InboundEventHandler.of("AccountDebitedEvent", r -> executed.add("transfer:debited:" + r.id())),
                        InboundEventHandler.of("SharedEvent", r -> executed.add("transfer:shared:" + r.id()))
                )
        );

        ReceiveInboundEventResource sample = sampleResource("EVT-1");
        accountDispatcher.dispatch("TransferRequestedEvent", sample);
        accountDispatcher.dispatch("SharedEvent", sample);
        transferDispatcher.dispatch("AccountDebitedEvent", sample);
        transferDispatcher.dispatch("SharedEvent", sample);

        assertThat(executed).containsExactly(
                "account:requested:EVT-1",
                "account:shared:EVT-1",
                "transfer:debited:EVT-1",
                "transfer:shared:EVT-1"
        );
        assertThat(accountDispatcher.queue()).isEqualTo(ACCOUNT_QUEUE);
        assertThat(accountDispatcher.registeredEventNames()).containsExactlyInAnyOrder("TransferRequestedEvent", "SharedEvent");
        assertThat(transferDispatcher.registeredEventNames()).containsExactlyInAnyOrder("AccountDebitedEvent", "SharedEvent");

        assertThatThrownBy(() -> transferDispatcher.dispatch("TransferRequestedEvent", sample))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class)
                .hasMessageContaining(TRANSFER_REPLY_QUEUE)
                .hasMessageContaining("TransferRequestedEvent");
    }

    /**
     * Feature: 單一邊界內重複註冊事件名稱啟動期 Fail-Fast 防呆
     *   Scenario: 同一個 Scoped 分派器內重複註冊相同 eventName 時立即拋出 IllegalStateException
     *     Given 兩個策略同時宣告處理 AccountDebitedEvent
     *     When 建立 InboundEventDispatcher
     *     Then 應立即拋出 IllegalStateException 防止靜默覆蓋
     */
    @Test
    void throwsIllegalStateExceptionOnDuplicateEventNameWithinSameScope() {
        InboundEventHandler first = InboundEventHandler.of("AccountDebitedEvent", r -> {});
        InboundEventHandler duplicate = InboundEventHandler.of("AccountDebitedEvent", r -> {});

        assertThatThrownBy(() -> new InboundEventDispatcher(TRANSFER_REPLY_QUEUE, List.of(first, duplicate)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Duplicate InboundEventHandler");
    }

    /**
     * Feature: 拒絕未註冊或缺少事件名稱之入站訊息（防止毒藥訊息無限重投）
     *   Scenario: 收到 null、空白或未知 eventName 時拋出 AmqpRejectAndDontRequeueException
     *     Given 已初始化空的 Scoped InboundEventDispatcher
     *     When 分派 eventName 為 null、空白或 UnknownEvent 之訊息
     *     Then 應一律拋出 AmqpRejectAndDontRequeueException
     */
    @Test
    void rejectsNullBlankOrUnknownEventNames() {
        InboundEventDispatcher dispatcher = new InboundEventDispatcher(TRANSFER_REPLY_QUEUE, List.of());
        ReceiveInboundEventResource sample = sampleResource("EVT-2");

        assertThatThrownBy(() -> dispatcher.dispatch(null, sample))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        assertThatThrownBy(() -> dispatcher.dispatch("  ", sample))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
        assertThatThrownBy(() -> dispatcher.dispatch("UnknownEvent", sample))
                .isInstanceOf(AmqpRejectAndDontRequeueException.class);
    }

    private ReceiveInboundEventResource sampleResource(String id) {
        return new ReceiveInboundEventResource(id, "T-1", 4, 1, "CORR-1", Map.of(), Instant.now());
    }
}
