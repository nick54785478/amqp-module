package com.example.amqp.presentation.controller;

import com.example.amqp.application.contract.dto.DlqTestGottenResult;
import com.example.amqp.application.port.in.TriggerDlqTestUseCase;
import com.example.amqp.presentation.assembler.DlqTestResourceAssembler;
import com.example.amqp.presentation.resource.in.TriggerDlqTestResource;
import com.example.amqp.presentation.resource.out.DlqTestTriggeredResource;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 死信佇列（DLQ）與重試測試 REST 控制器（Presentation Layer）。
 *
 * <p>提供一鍵觸發消費端例外以實測 AMQP 1.0 重試與原生 DLQ 路由的端點：
 * 支援 {@code NON_RETRYABLE}（0 次重試立即 {@code REJECTED} 進入 DLQ）與
 * {@code RETRYABLE}（走滿 3 次指數退避重試後 {@code REJECTED} 進入 DLQ）兩種模式，
 * 同時適用於 RabbitMQ 4.x（{@code demo.message.dlq}）與 Apache ActiveMQ Artemis（{@code DLQ}）。</p>
 */
@RestController
@RequestMapping("/api/dlq-tests")
@Tag(name = "DLQ & Retry Test", description = "一鍵觸發消費端例外以驗證 AMQP 1.0 退避重試與原生死信佇列（DLQ）")
public class DlqTestController {

    private final TriggerDlqTestUseCase triggerDlqTestUseCase;
    private final DlqTestResourceAssembler assembler;

    /**
     * 建立 DLQ 測試控制器。
     *
     * @param triggerDlqTestUseCase DLQ 測試入站埠
     * @param assembler             表現層組裝器
     */
    public DlqTestController(
            TriggerDlqTestUseCase triggerDlqTestUseCase,
            DlqTestResourceAssembler assembler) {
        this.triggerDlqTestUseCase = triggerDlqTestUseCase;
        this.assembler = assembler;
    }

    /**
     * 發送一筆會導致消費端刻意拋出例外的測試訊息至 {@code demo.message.queue}，以驗證重試與原生 DLQ 行為。
     *
     * @param resource 請求載體（可省略或傳入空 JSON，預設使用 {@code NON_RETRYABLE} 模式）
     * @return HTTP {@code 202 Accepted} 與已發布之測試訊息追蹤資訊
     */
    @PostMapping
    @Operation(
            summary = "觸發消費端例外以測試 DLQ 與重試",
            description = "向預設佇列（demo.message.queue）發送測試訊息，由 DlqTestAmqpListener 消費時刻意拋出例外："
                    + "NON_RETRYABLE 立即 0 重試 REJECT 進 DLQ；RETRYABLE 走滿 3 次退避重試後 REJECT 進 DLQ。")
    public ResponseEntity<DlqTestTriggeredResource> trigger(
            @RequestBody(required = false) TriggerDlqTestResource resource) {
        DlqTestGottenResult result = triggerDlqTestUseCase.trigger(assembler.toTriggerCommand(resource));
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(assembler.toTriggeredResource(result));
    }
}
