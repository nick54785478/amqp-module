package com.example.amqp.application.port.in;

import com.example.amqp.application.contract.dto.AccountGottenResult;
import com.example.amqp.application.contract.query.GetAccountQuery;
import com.example.amqp.domain.account.exception.AccountNotFoundException;
import com.example.amqp.domain.account.exception.InvalidAccountException;

/**
 * 查詢使用者帳戶用例介面（Inbound Port / Use Case）。
 *
 * <p>位於應用層 {@code port/in/}，遵循 CQRS 讀寫分離原則，供表現層控制器以唯讀查詢方式
 * 取得指定客戶之最新帳戶餘額與啟用／凍結狀態。</p>
 */
public interface GetAccountUseCase {

    /**
     * 依客戶識別碼查詢帳戶最新狀態與餘額。
     *
     * @param query 查詢帳戶條件物件（須提供非空白 {@code customerId}）
     * @return 使用者帳戶查詢結果 DTO
     * @throws InvalidAccountException  當查詢物件或 {@code customerId} 為空白時拋出
     * @throws AccountNotFoundException 當查無對應客戶帳戶時拋出
     */
    AccountGottenResult get(GetAccountQuery query);
}
