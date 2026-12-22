package com.example.amqp.application.port.in;

import com.example.amqp.application.contract.command.CreateAccountCommand;
import com.example.amqp.application.contract.command.CreditAccountCommand;
import com.example.amqp.application.contract.command.DebitAccountCommand;
import com.example.amqp.application.contract.command.DepositAccountCommand;
import com.example.amqp.application.contract.command.FreezeAccountCommand;
import com.example.amqp.application.contract.command.RefundAccountCommand;
import com.example.amqp.application.contract.dto.AccountGottenResult;
import com.example.amqp.domain.account.exception.AccountNotFoundException;
import com.example.amqp.domain.account.exception.InvalidAccountException;

/**
 * 管理使用者帳戶與轉帳 SAGA 帳務異動用例介面（Inbound Port / Use Case）。
 *
 * <p>位於應用層 {@code port/in/}，同時承接表現層 REST 請求（開戶、儲值、凍結）與
 * AMQP 1.0 監聽器（{@code AccountSagaAmqpListener}）分派之 SAGA 扣款、入帳與補償退款命令。
 * 所有寫入操作皆於資料庫交易內落地，並由 {@code AccountRepositoryPort} 於交易提交後自動發布領域事件。</p>
 */
public interface ManageAccountUseCase {

    /**
     * 開立新使用者帳戶並於交易提交後發布 {@code AccountCreatedEvent}。
     *
     * @param command 開戶命令（含客戶編號、持有人名稱與初始餘額）
     * @return 新建帳戶結果 DTO
     * @throws InvalidAccountException 當命令無效、初始餘額小於 0 或該客戶帳戶已存在時拋出
     */
    AccountGottenResult create(CreateAccountCommand command);

    /**
     * 為啟用中的既有帳戶增加可用餘額。
     *
     * @param command 儲值命令（含客戶編號與正數儲值金額）
     * @return 儲值後帳戶結果 DTO
     * @throws InvalidAccountException  當命令無效、金額小於等於 0 或帳戶已凍結時拋出
     * @throws AccountNotFoundException 當查無對應客戶帳戶時拋出
     */
    AccountGottenResult deposit(DepositAccountCommand command);

    /**
     * 凍結指定使用者帳戶（狀態轉為 {@code FROZEN}，禁止後續扣款與入帳）。
     *
     * @param command 凍結帳戶命令
     * @return 凍結後帳戶結果 DTO
     * @throws InvalidAccountException  當命令或客戶編號無效時拋出
     * @throws AccountNotFoundException 當查無對應客戶帳戶時拋出
     */
    AccountGottenResult freeze(FreezeAccountCommand command);

    /**
     * SAGA 正向步驟 1：執行轉出帳戶餘額扣款（具同 {@code transferId} 冪等保護）。
     *
     * <p>條件符合時扣減餘額並發布 {@code AccountDebitedEvent}；若帳戶凍結或餘額不足則不扣款，
     * 改發布高優先級 {@code AccountDebitFailedEvent}。</p>
     *
     * @param command 帳戶扣款命令
     * @return 處理後帳戶結果 DTO
     * @throws InvalidAccountException  當命令或金額欄位無效時拋出
     * @throws AccountNotFoundException 當查無轉出客戶帳戶時拋出
     */
    AccountGottenResult debit(DebitAccountCommand command);

    /**
     * SAGA 正向步驟 2：執行轉入帳戶入帳（具同 {@code transferId} 冪等保護）。
     *
     * <p>帳戶啟用時增加餘額並發布 {@code AccountCreditedEvent}；若帳戶已凍結則拒絕入帳，
     * 改發布高優先級 {@code AccountCreditFailedEvent} 觸發上游補償退款。</p>
     *
     * @param command 帳戶入帳命令
     * @return 處理後帳戶結果 DTO
     * @throws InvalidAccountException  當命令或金額欄位無效時拋出
     * @throws AccountNotFoundException 當查無轉入客戶帳戶時拋出
     */
    AccountGottenResult credit(CreditAccountCommand command);

    /**
     * SAGA 補償步驟：退還指定轉帳之原扣款金額（具冪等保護，未扣款或已退款時自動忽略）。
     *
     * <p>成功歸還餘額並將明細標記為 {@code REFUNDED} 後，於交易提交後發布高優先級
     * {@code AccountRefundedEvent}。</p>
     *
     * @param command 補償退款命令
     * @return 處理後帳戶結果 DTO
     * @throws InvalidAccountException  當命令或識別碼欄位無效時拋出
     * @throws AccountNotFoundException 當查無轉出客戶帳戶時拋出
     */
    AccountGottenResult refund(RefundAccountCommand command);
}
