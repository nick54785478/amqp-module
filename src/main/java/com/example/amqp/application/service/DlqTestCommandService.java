package com.example.amqp.application.service;

import com.example.amqp.application.assembler.DlqTestDtoAssembler;
import com.example.amqp.application.contract.command.FailDlqTestCommand;
import com.example.amqp.application.contract.command.PublishMessageCommand;
import com.example.amqp.application.contract.command.TriggerDlqTestCommand;
import com.example.amqp.application.contract.dto.DlqTestGottenResult;
import com.example.amqp.application.contract.dto.MessagePublishedResult;
import com.example.amqp.application.contract.event.EventPriority;
import com.example.amqp.application.port.in.TriggerDlqTestUseCase;
import com.example.amqp.application.port.out.MessagePublisherPort;
import lombok.extern.slf4j.Slf4j;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

/**
 * 死信佇列（DLQ）測試命令服務（Application Layer / Inbound Adapter）。
 *
 * <p>實作 {@link TriggerDlqTestUseCase}，協調 {@link MessagePublisherPort} 將測試訊息送往預設佇列
 * （{@code app.amqp.destination}），並於消費端收到後依失敗模式拋出不可重試（{@link IllegalArgumentException}）
 * 或可重試（{@link IllegalStateException}）例外，以驗證方案 A 退避重試與原生 DLQ 機制。</p>
 */
@Slf4j
public class DlqTestCommandService implements TriggerDlqTestUseCase {

    /**
     * 不可重試失敗模式常數（0 次重試立即送出 AMQP 1.0 {@code REJECTED} 進入 DLQ）。
     */
    public static final String MODE_NON_RETRYABLE = "NON_RETRYABLE";

    /**
     * 可重試失敗模式常數（走滿消費端指數退避重試後送出 AMQP 1.0 {@code REJECTED} 進入 DLQ）。
     */
    public static final String MODE_RETRYABLE = "RETRYABLE";

    /**
     * DLQ 測試事件名稱（寫入 {@code x-event-name} 標頭）。
     */
    public static final String EVENT_NAME = "DlqTestTriggeredEvent";

    /**
     * DLQ 測試失敗模式自訂標頭鍵名。
     */
    public static final String FAILURE_MODE_HEADER = "x-dlq-failure-mode";

    private static final String DEFAULT_TARGET_ID = "DLQ-TEST";
    private static final String DEFAULT_REASON = "Simulated consumer failure for DLQ verification";

    private final MessagePublisherPort messagePublisherPort;
    private final DlqTestDtoAssembler dtoAssembler;

    /**
     * 建立 DLQ 測試命令服務。
     *
     * @param messagePublisherPort 訊息發布輸出埠
     * @param dtoAssembler         DLQ 測試 DTO 組裝器
     */
    public DlqTestCommandService(
            MessagePublisherPort messagePublisherPort,
            DlqTestDtoAssembler dtoAssembler) {
        this.messagePublisherPort = messagePublisherPort;
        this.dtoAssembler = dtoAssembler;
    }

    /**
     * 驗證並正規化參數後，將測試訊息發布至系統預設測試佇列（{@code app.amqp.destination}）。
     *
     * @param command 觸發 DLQ 測試命令
     * @return 測試訊息發布結果 DTO
     * @throws IllegalArgumentException 當 {@code command} 為 null 或 {@code failureMode} 不支援時拋出
     */
    @Override
    public DlqTestGottenResult trigger(TriggerDlqTestCommand command) {
        if (command == null) {
            throw new IllegalArgumentException("TriggerDlqTestCommand must not be null");
        }
        String failureMode = normalizeFailureMode(command.failureMode());
        String reason = normalizeReason(command.reason());

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("failureMode", failureMode);
        payload.put("reason", reason);

        Map<String, Object> headers = Map.of(
                "x-event-name", EVENT_NAME,
                FAILURE_MODE_HEADER, failureMode
        );

        PublishMessageCommand publishCommand = new PublishMessageCommand(
                null,
                null,
                command.correlationId(),
                DEFAULT_TARGET_ID,
                EventPriority.NORMAL,
                payload,
                headers,
                Boolean.TRUE
        );

        MessagePublishedResult published = messagePublisherPort.publish(publishCommand);
        log.info("Published DLQ test message: messageId={}, destination={}, failureMode={}",
                published.messageId(), published.destination(), failureMode);
        return dtoAssembler.toGottenResult(published, failureMode, reason);
    }

    /**
     * 依入站測試訊息指示刻意拋出例外，以驗證消費端重試與原生 DLQ 路由。
     *
     * @param command 消費端模擬失敗命令
     * @throws IllegalArgumentException 當模式為 {@link #MODE_NON_RETRYABLE} 時拋出（0 次重試直接進 DLQ）
     * @throws IllegalStateException    當模式為 {@link #MODE_RETRYABLE} 時拋出（重試耗盡後進 DLQ）
     */
    @Override
    public void fail(FailDlqTestCommand command) {
        String messageId = command != null && command.messageId() != null ? command.messageId() : "unknown";
        String failureMode = normalizeFailureMode(command != null ? command.failureMode() : null);
        String reason = normalizeReason(command != null ? command.reason() : null);

        if (MODE_RETRYABLE.equals(failureMode)) {
            log.warn("Simulating RETRYABLE consumer failure for DLQ test: messageId={}, reason={}", messageId, reason);
            throw new IllegalStateException(
                    "Simulated retryable DLQ test failure (messageId=" + messageId + "): " + reason);
        }

        log.warn("Simulating NON_RETRYABLE consumer failure for DLQ test: messageId={}, reason={}", messageId, reason);
        throw new IllegalArgumentException(
                "Simulated non-retryable DLQ test failure (messageId=" + messageId + "): " + reason);
    }

    /**
     * 正規化並驗證模擬失敗模式，空白時預設為 {@link #MODE_NON_RETRYABLE}。
     *
     * @param rawMode 原始失敗模式字串
     * @return 正規化後之失敗模式（{@link #MODE_NON_RETRYABLE} 或 {@link #MODE_RETRYABLE}）
     * @throws IllegalArgumentException 當輸入值非支援的模式時拋出
     */
    private static String normalizeFailureMode(String rawMode) {
        if (rawMode == null || rawMode.isBlank()) {
            return MODE_NON_RETRYABLE;
        }
        String normalized = rawMode.trim().toUpperCase(Locale.ROOT);
        if (!MODE_NON_RETRYABLE.equals(normalized) && !MODE_RETRYABLE.equals(normalized)) {
            throw new IllegalArgumentException(
                    "Unsupported failureMode '" + rawMode + "'; supported values: NON_RETRYABLE, RETRYABLE");
        }
        return normalized;
    }

    /**
     * 正規化錯誤說明，空白時回傳預設測試訊息。
     *
     * @param rawReason 原始錯誤說明
     * @return 生效之錯誤說明
     */
    private static String normalizeReason(String rawReason) {
        if (rawReason == null || rawReason.isBlank()) {
            return DEFAULT_REASON;
        }
        return rawReason.trim();
    }
}
