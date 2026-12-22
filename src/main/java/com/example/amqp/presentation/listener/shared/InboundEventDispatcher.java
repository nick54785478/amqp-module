package com.example.amqp.presentation.listener.shared;

import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * 單一佇列／單一 SAGA 邊界專用之 AMQP 1.0 入站事件策略分派器（Scoped Strategy Dispatcher）。
 *
 * <p>本類別為 {@code amqp-module} 提供的共用元件，<strong>刻意不註冊為全域單例 Bean</strong>：
 * 應由各 SAGA 或多事件佇列各自建立獨立實例（透過各自切片內的標記子介面進行編譯期邊界隔離）；
 * 若一般 EDA 監聽器僅消費單一事件，無須強制套用本分派器。</p>
 */
@Slf4j
public class InboundEventDispatcher {

    private final String queue;
    private final Map<String, InboundEventHandler> registry;

    /**
     * 為指定佇列／SAGA 邊界建立專屬入站事件分派器。
     *
     * @param queue    所屬 AMQP 1.0 佇列位址（例如 {@code /queues/transfer.saga.reply.queue}）
     * @param handlers 屬於此邊界之策略清單（可為空清單）
     * @throws IllegalArgumentException 當 {@code queue} 為空白或清單內含無效策略時拋出
     * @throws IllegalStateException    當此邊界內存在重複的 {@code eventName} 策略註冊時拋出
     */
    public InboundEventDispatcher(String queue, List<? extends InboundEventHandler> handlers) {
        if (queue == null || queue.isBlank()) {
            throw new IllegalArgumentException("InboundEventDispatcher.queue must not be null or blank");
        }
        this.queue = queue.trim();

        Map<String, InboundEventHandler> map = new LinkedHashMap<>();
        if (handlers != null) {
            for (InboundEventHandler handler : handlers) {
                if (handler == null) {
                    throw new IllegalArgumentException("InboundEventHandler entry must not be null");
                }
                String rawName = handler.eventName();
                if (rawName == null || rawName.isBlank()) {
                    throw new IllegalArgumentException("InboundEventHandler.eventName must not be null or blank");
                }
                String eventName = rawName.trim();
                InboundEventHandler previous = map.putIfAbsent(eventName, handler);
                if (previous != null) {
                    throw new IllegalStateException(
                            "Duplicate InboundEventHandler registered on queue='"
                                    + this.queue + "' for eventName='" + eventName + "'");
                }
            }
        }
        this.registry = Map.copyOf(map);
        log.info("Initialized scoped InboundEventDispatcher for queue='{}' with {} handler(s)",
                this.queue, this.registry.size());
    }

    /**
     * 依事件名稱查找本邊界對應策略並執行處理。
     *
     * @param eventName AMQP 標頭 {@code x-event-name}
     * @param resource  入站事件載體
     * @throws AmqpRejectAndDontRequeueException 當 {@code eventName} 為空或本邊界未註冊對應策略時拋出
     */
    public void dispatch(String eventName, ReceiveInboundEventResource resource) {
        Optional<InboundEventHandler> handlerOpt = resolve(eventName);
        if (handlerOpt.isEmpty()) {
            log.warn("Rejecting unsupported inbound event on queue='{}': eventName='{}'", queue, eventName);
            throw new AmqpRejectAndDontRequeueException(
                    "Unsupported inbound event on queue '" + queue + "': " + eventName);
        }
        handlerOpt.get().handle(resource);
    }

    /**
     * 查詢本邊界是否已註冊指定事件之處理策略。
     *
     * @param eventName 事件名稱
     * @return 對應策略（若未註冊或參數空白則為空）
     */
    public Optional<InboundEventHandler> resolve(String eventName) {
        if (eventName == null || eventName.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(registry.get(eventName.trim()));
    }

    /**
     * 取得本分派器所屬之 AMQP 1.0 佇列位址。
     *
     * @return 佇列位址
     */
    public String queue() {
        return queue;
    }

    /**
     * 取得本邊界已註冊之全部事件名稱集合（供測試與啟動診斷使用）。
     *
     * @return 不可變事件名稱集合
     */
    public Set<String> registeredEventNames() {
        return registry.keySet();
    }
}
