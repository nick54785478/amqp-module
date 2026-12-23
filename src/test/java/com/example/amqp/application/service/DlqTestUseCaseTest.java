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
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * {@link TriggerDlqTestUseCase}（{@link DlqTestCommandService}）單元測試。
 *
 * <p>驗證觸發 DLQ 測試訊息發布、失敗模式驗證與消費端刻意拋出不可重試／可重試例外之行為。</p>
 */
class DlqTestUseCaseTest {

    private MessagePublisherPort messagePublisherPort;
    private TriggerDlqTestUseCase useCase;

    @BeforeEach
    void setUp() {
        messagePublisherPort = mock(MessagePublisherPort.class);
        useCase = new DlqTestCommandService(messagePublisherPort, new DlqTestDtoAssembler());
    }

    /**
     * Feature: 觸發 DLQ 測試訊息發布
     *   Scenario: 未指定 failureMode 與 reason 時採用預設 NON_RETRYABLE 發布至預設測試佇列
     *     Given MessagePublisherPort 可正常發布並回傳已確認結果
     *     When 呼叫 trigger(new TriggerDlqTestCommand(null, null, "dlq-corr-01"))
     *     Then 應發布一筆標頭含 x-event-name=DlqTestTriggeredEvent 與 x-dlq-failure-mode=NON_RETRYABLE 的訊息
     *     And 回傳結果的 failureMode 為 NON_RETRYABLE 且保留對應之 messageId 與 destination
     */
    @Test
    void triggerDefaultsToNonRetryableAndPublishesToDefaultQueue() {
        Instant now = Instant.parse("2026-12-24T00:00:00Z");
        when(messagePublisherPort.publish(any(PublishMessageCommand.class)))
                .thenReturn(new MessagePublishedResult(
                        "msg-001", "/queues/demo.message.queue", "dlq-corr-01", "DLQ-TEST", EventPriority.NORMAL, now));

        DlqTestGottenResult result = useCase.trigger(new TriggerDlqTestCommand(null, null, "dlq-corr-01"));

        ArgumentCaptor<PublishMessageCommand> captor = ArgumentCaptor.forClass(PublishMessageCommand.class);
        verify(messagePublisherPort).publish(captor.capture());

        PublishMessageCommand sent = captor.getValue();
        assertThat(sent.destination()).isNull();
        assertThat(sent.correlationId()).isEqualTo("dlq-corr-01");
        assertThat(sent.headers())
                .containsEntry("x-event-name", DlqTestCommandService.EVENT_NAME)
                .containsEntry(DlqTestCommandService.FAILURE_MODE_HEADER, DlqTestCommandService.MODE_NON_RETRYABLE);
        assertThat(sent.payload()).isInstanceOf(Map.class);

        assertThat(result.messageId()).isEqualTo("msg-001");
        assertThat(result.correlationId()).isEqualTo("dlq-corr-01");
        assertThat(result.destination()).isEqualTo("/queues/demo.message.queue");
        assertThat(result.failureMode()).isEqualTo(DlqTestCommandService.MODE_NON_RETRYABLE);
        assertThat(result.reason()).isNotBlank();
        assertThat(result.publishedAt()).isEqualTo(now);
    }

    /**
     * Feature: 觸發 DLQ 測試訊息發布
     *   Scenario: 指定小寫 retryable 模式與自訂錯誤原因
     *     Given MessagePublisherPort 可正常發布訊息
     *     When 呼叫 trigger(new TriggerDlqTestCommand("retryable", "DB timeout", "dlq-corr-02"))
     *     Then 應正規化為 RETRYABLE 並寫入標頭與回傳結果
     */
    @Test
    void triggerNormalizesRetryableModeAndPreservesCustomReason() {
        Instant now = Instant.parse("2026-12-24T00:05:00Z");
        when(messagePublisherPort.publish(any(PublishMessageCommand.class)))
                .thenReturn(new MessagePublishedResult(
                        "msg-002", "demo.message.queue", "dlq-corr-02", "DLQ-TEST", EventPriority.NORMAL, now));

        DlqTestGottenResult result = useCase.trigger(
                new TriggerDlqTestCommand("retryable", "Simulated DB timeout", "dlq-corr-02"));

        ArgumentCaptor<PublishMessageCommand> captor = ArgumentCaptor.forClass(PublishMessageCommand.class);
        verify(messagePublisherPort).publish(captor.capture());
        assertThat(captor.getValue().headers())
                .containsEntry(DlqTestCommandService.FAILURE_MODE_HEADER, DlqTestCommandService.MODE_RETRYABLE);

        assertThat(result.failureMode()).isEqualTo(DlqTestCommandService.MODE_RETRYABLE);
        assertThat(result.reason()).isEqualTo("Simulated DB timeout");
    }

    /**
     * Feature: 觸發 DLQ 測試參數驗證
     *   Scenario: 傳入不支援的 failureMode 時應立即失敗
     *     Given 呼叫端傳入未知的 failureMode "UNKNOWN_MODE"
     *     When 呼叫 trigger(...)
     *     Then 應立即拋出 IllegalArgumentException 拒絕發布
     */
    @Test
    void triggerRejectsUnsupportedFailureMode() {
        assertThatThrownBy(() -> useCase.trigger(new TriggerDlqTestCommand("UNKNOWN_MODE", "bad", null)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported failureMode");
    }

    /**
     * Feature: 消費端模擬失敗以驗證原生 DLQ
     *   Scenario: NON_RETRYABLE 模式應拋出不可重試的 IllegalArgumentException（0 次重試立即進 DLQ）
     *     Given 消費端收到 failureMode 為 NON_RETRYABLE 之測試命令
     *     When 呼叫 fail(...)
     *     Then 應拋出包含 messageId 與自訂原因之 IllegalArgumentException
     */
    @Test
    void failThrowsIllegalArgumentExceptionForNonRetryableMode() {
        FailDlqTestCommand command = new FailDlqTestCommand(
                "msg-dlq-1", "corr-1", "NON_RETRYABLE", "Poison payload test");

        assertThatThrownBy(() -> useCase.fail(command))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("msg-dlq-1")
                .hasMessageContaining("Poison payload test");
    }

    /**
     * Feature: 消費端模擬失敗以驗證指數退避重試與 DLQ
     *   Scenario: RETRYABLE 模式應拋出可重試的 IllegalStateException（走滿 3 次退避重試後進 DLQ）
     *     Given 消費端收到 failureMode 為 RETRYABLE 之測試命令
     *     When 呼叫 fail(...)
     *     Then 應拋出包含 messageId 與自訂原因之 IllegalStateException
     */
    @Test
    void failThrowsIllegalStateExceptionForRetryableMode() {
        FailDlqTestCommand command = new FailDlqTestCommand(
                "msg-dlq-2", "corr-2", "RETRYABLE", "Transient DB outage");

        assertThatThrownBy(() -> useCase.fail(command))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("msg-dlq-2")
                .hasMessageContaining("Transient DB outage");
    }
}
