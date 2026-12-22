package com.example.amqp.application.service;

import com.example.amqp.application.assembler.TransferDtoAssembler;
import com.example.amqp.application.contract.command.CompleteTransferCommand;
import com.example.amqp.application.contract.command.CompleteTransferCompensationCommand;
import com.example.amqp.application.contract.command.FailTransferBeforeDebitCommand;
import com.example.amqp.application.contract.command.MarkTransferDebitedCommand;
import com.example.amqp.application.contract.command.RequestTransferCommand;
import com.example.amqp.application.contract.command.StartTransferCompensationCommand;
import com.example.amqp.application.contract.dto.TransferGottenResult;
import com.example.amqp.application.port.in.AdvanceTransferSagaUseCase;
import com.example.amqp.application.port.in.RequestTransferUseCase;
import com.example.amqp.application.port.out.TransferRepositoryPort;
import com.example.amqp.domain.transfer.aggregate.root.Transfer;
import com.example.amqp.domain.transfer.aggregate.vo.TransferId;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;
import com.example.amqp.domain.transfer.exception.TransferNotFoundException;
import org.springframework.transaction.annotation.Transactional;

/**
 * 轉帳命令應用服務（Application Layer / CQRS CommandService）。
 *
 * <p>同時實作 {@link RequestTransferUseCase}（對外發起轉帳）與 {@link AdvanceTransferSagaUseCase}
 * （消費帳戶回覆事件推進 SAGA 狀態機），負責管理 {@link Transfer} 聚合根交易邊界、
 * 持久化與交易提交後（{@code AFTER_COMMIT}）之 AMQP 1.0 領域事件發布。</p>
 */
@Transactional
public class TransferCommandService implements RequestTransferUseCase, AdvanceTransferSagaUseCase {

    private final TransferRepositoryPort transferRepositoryPort;
    private final TransferDtoAssembler assembler;

    /**
     * 建立轉帳命令應用服務。
     *
     * @param transferRepositoryPort 轉帳持久化與領域事件發布出站埠
     * @param assembler              轉帳領域模型至應用層 DTO 組裝器
     */
    public TransferCommandService(
            TransferRepositoryPort transferRepositoryPort,
            TransferDtoAssembler assembler) {
        this.transferRepositoryPort = transferRepositoryPort;
        this.assembler = assembler;
    }

    /**
     * 發起新轉帳請求並啟動 SAGA（建立 {@code PENDING} 轉帳單並發布 {@code TransferRequestedEvent}）。
     *
     * @param command 發起轉帳命令
     * @return 新建立之轉帳結果 DTO（含 {@code transferId} 與 {@code sagaId}）
     * @throws InvalidTransferException 當命令為 {@code null} 或參數違反領域規則（如同帳戶自轉、金額 {@code <= 0}）時拋出
     */
    @Override
    public TransferGottenResult request(RequestTransferCommand command) {
        if (command == null) {
            throw new InvalidTransferException("RequestTransferCommand must not be null");
        }
        Transfer transfer = Transfer.request(command.fromCustomerId(), command.toCustomerId(), command.amount());
        return assembler.toGottenResult(transferRepositoryPort.save(transfer));
    }

    /**
     * 處理轉出帳戶扣款成功回覆，推進狀態為 {@code DEBITED} 並發布 {@code TransferDebitedEvent} 觸發轉入帳戶入帳。
     *
     * @param command 標記已扣款命令
     * @return 狀態更新後之轉帳結果 DTO
     * @throws InvalidTransferException  當命令或 {@code transferId}/{@code debitTransactionId} 無效時拋出
     * @throws TransferNotFoundException 當查無對應轉帳紀錄時拋出
     */
    @Override
    public TransferGottenResult markSourceDebited(MarkTransferDebitedCommand command) {
        if (command == null) {
            throw new InvalidTransferException("MarkTransferDebitedCommand must not be null");
        }
        Transfer transfer = loadTransfer(command.transferId());
        transfer.markSourceDebited(command.debitTransactionId());
        return assembler.toGottenResult(transferRepositoryPort.save(transfer));
    }

    /**
     * 處理轉入帳戶入帳成功回覆，收斂轉帳至終態 {@code COMPLETED} 並發布 {@code TransferCompletedEvent}。
     *
     * @param command 完成轉帳命令
     * @return 完成後之轉帳結果 DTO
     * @throws InvalidTransferException  當命令或欄位無效時拋出
     * @throws TransferNotFoundException 當查無對應轉帳紀錄時拋出
     */
    @Override
    public TransferGottenResult completeTransfer(CompleteTransferCommand command) {
        if (command == null) {
            throw new InvalidTransferException("CompleteTransferCommand must not be null");
        }
        Transfer transfer = loadTransfer(command.transferId());
        transfer.complete(command.creditTransactionId());
        return assembler.toGottenResult(transferRepositoryPort.save(transfer));
    }

    /**
     * 處理轉出帳戶扣款失敗回覆（免補償快速失敗），收斂轉帳至 {@code FAILED} 並發布 {@code TransferFailedEvent}。
     *
     * @param command 扣款前失敗命令
     * @return 收斂失敗後之轉帳結果 DTO
     * @throws InvalidTransferException  當命令或失敗原因無效時拋出
     * @throws TransferNotFoundException 當查無對應轉帳紀錄時拋出
     */
    @Override
    public TransferGottenResult failBeforeDebit(FailTransferBeforeDebitCommand command) {
        if (command == null) {
            throw new InvalidTransferException("FailTransferBeforeDebitCommand must not be null");
        }
        Transfer transfer = loadTransfer(command.transferId());
        transfer.failBeforeDebit(command.reason());
        return assembler.toGottenResult(transferRepositoryPort.save(transfer));
    }

    /**
     * 處理轉入帳戶入帳失敗回覆，推進狀態為 {@code COMPENSATING} 並發布高優先級 {@code TransferCompensationStartedEvent}。
     *
     * @param command 啟動補償命令
     * @return 進入補償狀態後之轉帳結果 DTO
     * @throws InvalidTransferException  當命令或失敗原因無效時拋出
     * @throws TransferNotFoundException 當查無對應轉帳紀錄時拋出
     */
    @Override
    public TransferGottenResult startCompensation(StartTransferCompensationCommand command) {
        if (command == null) {
            throw new InvalidTransferException("StartTransferCompensationCommand must not be null");
        }
        Transfer transfer = loadTransfer(command.transferId());
        transfer.startCompensation(command.reason());
        return assembler.toGottenResult(transferRepositoryPort.save(transfer));
    }

    /**
     * 處理轉出帳戶退款完成回覆，將補償中之轉帳收斂為終態 {@code FAILED} 並發布 {@code TransferFailedEvent}。
     *
     * @param command 完成補償命令
     * @return 補償完成後之轉帳結果 DTO
     * @throws InvalidTransferException  當命令或 {@code transferId} 無效時拋出
     * @throws TransferNotFoundException 當查無對應轉帳紀錄時拋出
     */
    @Override
    public TransferGottenResult completeCompensation(CompleteTransferCompensationCommand command) {
        if (command == null) {
            throw new InvalidTransferException("CompleteTransferCompensationCommand must not be null");
        }
        Transfer transfer = loadTransfer(command.transferId());
        transfer.completeCompensation();
        return assembler.toGottenResult(transferRepositoryPort.save(transfer));
    }

    /**
     * 依轉帳識別碼載入既有轉帳聚合根，不存在時拋出 {@link TransferNotFoundException}。
     *
     * @param rawTransferId 原始轉帳識別碼字串
     * @return 對應之 {@link Transfer} 聚合根
     */
    private Transfer loadTransfer(String rawTransferId) {
        TransferId transferId = TransferId.of(rawTransferId);
        return transferRepositoryPort.findById(transferId)
                .orElseThrow(() -> new TransferNotFoundException(transferId.value()));
    }
}
