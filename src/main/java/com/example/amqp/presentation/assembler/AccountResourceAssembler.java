package com.example.amqp.presentation.assembler;

import com.example.amqp.application.contract.command.CreateAccountCommand;
import com.example.amqp.application.contract.command.DepositAccountCommand;
import com.example.amqp.application.contract.command.FreezeAccountCommand;
import com.example.amqp.application.contract.dto.AccountGottenResult;
import com.example.amqp.application.contract.query.GetAccountQuery;
import com.example.amqp.presentation.resource.in.CreateAccountResource;
import com.example.amqp.presentation.resource.in.DepositAccountResource;
import com.example.amqp.presentation.resource.out.AccountRetrievedResource;

/**
 * 使用者帳戶表現層組裝器（Presentation Layer / Anti-Corruption Layer Assembler）。
 *
 * <p>負責隔離外部 REST 請求／回應載體（{@code resource/in/}、{@code resource/out/}）與應用層契約
 * （Command、Query、DTO），確保 {@code Resource} 物件維持純資料載體職責而不承擔任何轉換邏輯。</p>
 */
public class AccountResourceAssembler {

    /**
     * 將開戶請求載體轉換為應用層建立帳戶命令。
     *
     * @param resource 建立帳戶請求載體（可為 {@code null}）
     * @return 建立帳戶命令；若輸入為 {@code null} 則回傳 {@code null}
     */
    public CreateAccountCommand toCreateCommand(CreateAccountResource resource) {
        if (resource == null) {
            return null;
        }
        return new CreateAccountCommand(resource.customerId(), resource.ownerName(), resource.initialBalance());
    }

    /**
     * 將路徑參數與儲值請求載體組裝為應用層儲值命令。
     *
     * @param customerId 目標客戶識別碼（來自 REST 路徑參數）
     * @param resource   帳戶儲值請求載體（可為 {@code null}）
     * @return 帳戶儲值命令；若請求載體為 {@code null} 則回傳 {@code null}
     */
    public DepositAccountCommand toDepositCommand(String customerId, DepositAccountResource resource) {
        if (resource == null) {
            return null;
        }
        return new DepositAccountCommand(customerId, resource.amount());
    }

    /**
     * 將客戶識別碼封裝為應用層凍結帳戶命令。
     *
     * @param customerId 欲凍結之客戶識別碼
     * @return 凍結帳戶命令
     */
    public FreezeAccountCommand toFreezeCommand(String customerId) {
        return new FreezeAccountCommand(customerId);
    }

    /**
     * 將客戶識別碼封裝為應用層帳戶查詢物件。
     *
     * @param customerId 欲查詢之客戶識別碼
     * @return 查詢帳戶 Query 物件
     */
    public GetAccountQuery toGetQuery(String customerId) {
        return new GetAccountQuery(customerId);
    }

    /**
     * 將應用層帳戶查詢結果轉換為對外回傳之表現層回應載體。
     *
     * @param result 應用層帳戶結果 DTO
     * @return 對外回應之 {@link AccountRetrievedResource}
     */
    public AccountRetrievedResource toRetrievedResource(AccountGottenResult result) {
        return new AccountRetrievedResource(
                result.accountId(),
                result.customerId(),
                result.ownerName(),
                result.balance(),
                result.status(),
                result.createdAt(),
                result.updatedAt()
        );
    }
}
