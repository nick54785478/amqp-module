package com.example.amqp.application.port.in;

import com.example.amqp.application.contract.command.FailDlqTestCommand;
import com.example.amqp.application.contract.command.TriggerDlqTestCommand;
import com.example.amqp.application.contract.dto.DlqTestGottenResult;

/**
 * 觸發死信佇列（DLQ）與重試測試入站埠（Inbound Port / UseCase）。
 *
 * <p>提供端到端驗證消費端例外處理、退避重試與原生 DLQ 路由的業務合約：
 * 一端透過 {@link #trigger(TriggerDlqTestCommand)} 發布測試訊息至預設測試佇列，
 * 另一端由入站監聽器呼叫 {@link #fail(FailDlqTestCommand)} 拋出指定類型之模擬例外。</p>
 */
public interface TriggerDlqTestUseCase {

    /**
     * 發布一筆 DLQ 測試訊息至系統預設 AMQP 1.0 測試佇列（{@code app.amqp.destination}）。
     *
     * @param command 觸發 DLQ 測試命令
     * @return 測試訊息發布結果 DTO
     * @throws IllegalArgumentException 當 {@code failureMode} 非 {@code NON_RETRYABLE} 或 {@code RETRYABLE} 時拋出
     */
    DlqTestGottenResult trigger(TriggerDlqTestCommand command);

    /**
     * 依入站測試命令刻意拋出指定類型例外，以觸發消費端重試策略與原生 AMQP 1.0 {@code REJECTED} 進 DLQ。
     *
     * @param command 消費端模擬失敗命令
     * @throws IllegalArgumentException 當 {@code failureMode} 為 {@code NON_RETRYABLE}（0 次重試立即拒收）時拋出
     * @throws IllegalStateException    當 {@code failureMode} 為 {@code RETRYABLE}（走滿退避重試後拒收）時拋出
     */
    void fail(FailDlqTestCommand command);
}
