package com.example.amqp.presentation.listener.demo;

import com.example.amqp.application.port.in.TriggerDlqTestUseCase;
import com.example.amqp.application.service.DlqTestCommandService;
import com.example.amqp.presentation.assembler.DlqTestResourceAssembler;
import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;
import org.springframework.amqp.client.annotation.AmqpListener;
import org.springframework.messaging.handler.annotation.Header;

/**
 * 死信佇列（DLQ）測試專用 AMQP 1.0 入站監聽器（Presentation Layer / Inbound Adapter）。
 *
 * <p>訂閱系統預設測試佇列（{@code app.amqp.destination}：RabbitMQ 4.x 為 {@code /queues/demo.message.queue}，
 * ActiveMQ Artemis 為 {@code demo.message.queue}），將收到之測試訊息轉換為命令並委派給
 * {@link TriggerDlqTestUseCase#fail} 刻意拋出例外，以端到端驗證消費端退避重試與原生 DLQ 路由。</p>
 */
public class DlqTestAmqpListener {

    private final TriggerDlqTestUseCase triggerDlqTestUseCase;
    private final DlqTestResourceAssembler assembler;

    /**
     * 建立 DLQ 測試入站監聽器。
     *
     * @param triggerDlqTestUseCase DLQ 測試入站埠
     * @param assembler             表現層組裝器
     */
    public DlqTestAmqpListener(
            TriggerDlqTestUseCase triggerDlqTestUseCase,
            DlqTestResourceAssembler assembler) {
        this.triggerDlqTestUseCase = triggerDlqTestUseCase;
        this.assembler = assembler;
    }

    /**
     * 接收預設測試佇列入站訊息並觸發模擬失敗例外，驗證 AMQP 1.0 {@code REJECTED} 與原生 DLQ 行為。
     *
     * @param resource    入站事件載體
     * @param failureMode 來自標頭 {@code x-dlq-failure-mode} 之失敗模式
     */
    @AmqpListener(
            id = "dlqTestListener",
            addresses = "${app.amqp.destination:/queues/demo.message.queue}")
    public void onMessage(
            ReceiveInboundEventResource resource,
            @Header(name = DlqTestCommandService.FAILURE_MODE_HEADER, required = false) String failureMode) {
        triggerDlqTestUseCase.fail(assembler.toFailCommand(resource, failureMode));
    }
}
