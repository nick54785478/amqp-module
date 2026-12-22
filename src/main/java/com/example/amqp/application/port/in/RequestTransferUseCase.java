package com.example.amqp.application.port.in;

import com.example.amqp.application.contract.command.RequestTransferCommand;
import com.example.amqp.application.contract.dto.TransferGottenResult;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;

/**
 * 發起轉帳用例介面（Inbound Port / Use Case）。
 *
 * <p>位於應用層 {@code port/in/}，作為啟動帳戶轉帳 SAGA 的入口業務合約：建立處於
 * {@code PENDING} 狀態之 {@code Transfer} 聚合根，並於交易提交後自動發布
 * {@code TransferRequestedEvent} 觸發下游轉出帳戶扣款。</p>
 */
public interface RequestTransferUseCase {

    /**
     * 發起一筆新的帳戶轉帳請求並啟動 SAGA。
     *
     * @param command 發起轉帳命令（含轉出客戶、轉入客戶與正數轉帳金額）
     * @return 新建立之轉帳結果 DTO（含系統產生之 {@code transferId} 與 {@code sagaId}）
     * @throws InvalidTransferException 當命令為空、轉出與轉入帳戶相同或轉帳金額小於等於 0 時拋出
     */
    TransferGottenResult request(RequestTransferCommand command);
}
