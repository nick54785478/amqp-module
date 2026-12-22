package com.example.amqp.application.port.in;

import com.example.amqp.application.contract.command.CompleteTransferCommand;
import com.example.amqp.application.contract.command.CompleteTransferCompensationCommand;
import com.example.amqp.application.contract.command.FailTransferBeforeDebitCommand;
import com.example.amqp.application.contract.command.MarkTransferDebitedCommand;
import com.example.amqp.application.contract.command.StartTransferCompensationCommand;
import com.example.amqp.application.contract.dto.TransferGottenResult;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;
import com.example.amqp.domain.transfer.exception.InvalidTransferStateException;
import com.example.amqp.domain.transfer.exception.TransferNotFoundException;

/**
 * 推進轉帳 SAGA 狀態用例介面（Inbound Port / Use Case）。
 *
 * <p>位於應用層 {@code port/in/}，作為轉帳 SAGA 回覆監聽器（{@code TransferSagaReplyAmqpListener}）
 * 驅動 {@code Transfer} 聚合根狀態機演進的統一業務合約。每個方法皆在資料庫交易內執行，
 * 並於交易提交後由 {@code TransferRepositoryPort} 自動發布對應領域事件至 AMQP 1.0。</p>
 */
public interface AdvanceTransferSagaUseCase {

    /**
     * SAGA 正向步驟 1：標記轉出帳戶已扣款完成。
     *
     * <p>將轉帳狀態由 {@code PENDING} 推進至 {@code DEBITED}，並於交易提交後發布
     * {@code TransferDebitedEvent} 通知帳戶服務執行轉入帳戶入帳。</p>
     *
     * @param command 標記扣款完成命令（包含轉帳識別碼與扣款交易單號）
     * @return 更新後的轉帳結果 DTO
     * @throws InvalidTransferException      當命令或必要欄位為空時拋出
     * @throws TransferNotFoundException     當查無對應轉帳紀錄時拋出
     * @throws InvalidTransferStateException 當轉帳目前狀態不允許轉為 {@code DEBITED} 時拋出
     */
    TransferGottenResult markSourceDebited(MarkTransferDebitedCommand command);

    /**
     * SAGA 正向終點：確認轉入帳戶已入帳並完成轉帳。
     *
     * <p>將轉帳狀態由 {@code DEBITED} 推進至終態 {@code COMPLETED}，並於交易提交後發布
     * {@code TransferCompletedEvent}。</p>
     *
     * @param command 完成轉帳命令（包含轉帳識別碼與入帳交易單號）
     * @return 更新後的轉帳結果 DTO
     * @throws InvalidTransferException      當命令或必要欄位為空時拋出
     * @throws TransferNotFoundException     當查無對應轉帳紀錄時拋出
     * @throws InvalidTransferStateException 當轉帳目前狀態不為 {@code DEBITED} 時拋出
     */
    TransferGottenResult completeTransfer(CompleteTransferCommand command);

    /**
     * 扣款前快速失敗：當轉出帳戶扣款失敗（如餘額不足）時直接關閉轉帳。
     *
     * <p>因尚未實際扣款無須補償，直接將轉帳狀態由 {@code PENDING} 轉為終態 {@code FAILED}，
     * 並於交易提交後發布 {@code TransferFailedEvent}。</p>
     *
     * @param command 扣款前失敗命令（包含轉帳識別碼與失敗原因）
     * @return 更新後的轉帳結果 DTO
     * @throws InvalidTransferException      當命令或失敗原因為空時拋出
     * @throws TransferNotFoundException     當查無對應轉帳紀錄時拋出
     * @throws InvalidTransferStateException 當轉帳目前狀態不為 {@code PENDING} 時拋出
     */
    TransferGottenResult failBeforeDebit(FailTransferBeforeDebitCommand command);

    /**
     * SAGA 補償起點：當轉入帳戶入帳失敗（如帳戶凍結）時啟動退款補償。
     *
     * <p>將轉帳狀態由 {@code DEBITED} 轉為 {@code COMPENSATING}，並於交易提交後發布高優先級（{@code 9}）
     * {@code TransferCompensationStartedEvent} 通知帳戶服務退還轉出帳戶原扣款金額。</p>
     *
     * @param command 啟動補償命令（包含轉帳識別碼與入帳失敗原因）
     * @return 更新後的轉帳結果 DTO
     * @throws InvalidTransferException      當命令或失敗原因為空時拋出
     * @throws TransferNotFoundException     當查無對應轉帳紀錄時拋出
     * @throws InvalidTransferStateException 當轉帳目前狀態不為 {@code DEBITED} 時拋出
     */
    TransferGottenResult startCompensation(StartTransferCompensationCommand command);

    /**
     * SAGA 補償終點：確認轉出帳戶已完成補償退款並關閉轉帳。
     *
     * <p>將轉帳狀態由 {@code COMPENSATING} 轉為終態 {@code FAILED}，並於交易提交後發布
     * {@code TransferFailedEvent}。</p>
     *
     * @param command 完成補償命令（包含轉帳識別碼）
     * @return 更新後的轉帳結果 DTO
     * @throws InvalidTransferException      當命令為空時拋出
     * @throws TransferNotFoundException     當查無對應轉帳紀錄時拋出
     * @throws InvalidTransferStateException 當轉帳目前狀態不為 {@code COMPENSATING} 時拋出
     */
    TransferGottenResult completeCompensation(CompleteTransferCompensationCommand command);
}
