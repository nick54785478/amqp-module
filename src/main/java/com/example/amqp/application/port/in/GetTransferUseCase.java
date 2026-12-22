package com.example.amqp.application.port.in;

import com.example.amqp.application.contract.dto.TransferGottenResult;
import com.example.amqp.application.contract.query.GetTransferQuery;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;
import com.example.amqp.domain.transfer.exception.TransferNotFoundException;

/**
 * 查詢轉帳狀態用例介面（Inbound Port / Use Case）。
 *
 * <p>位於應用層 {@code port/in/}，遵循 CQRS 讀寫分離原則，供表現層控制器以唯讀交易查詢
 * 單筆轉帳 SAGA 之目前狀態、扣款／入帳交易單號與失敗原因。</p>
 */
public interface GetTransferUseCase {

    /**
     * 依轉帳識別碼查詢單筆轉帳最新 SAGA 狀態。
     *
     * @param query 查詢轉帳條件物件（須提供非空白 {@code transferId}）
     * @return 轉帳查詢結果 DTO
     * @throws InvalidTransferException  當查詢物件或 {@code transferId} 為空白時拋出
     * @throws TransferNotFoundException 當查無對應轉帳紀錄時拋出
     */
    TransferGottenResult get(GetTransferQuery query);
}
