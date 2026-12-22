package com.example.amqp.application.assembler;

import com.example.amqp.application.contract.dto.AccountGottenResult;
import com.example.amqp.domain.account.aggregate.root.Account;

/**
 * 使用者帳戶應用層 DTO 組裝器（Assembler）。
 */
public class AccountDtoAssembler {

    /**
     * 將 {@link Account} 聚合根轉換為純資料載體 {@link AccountGottenResult}。
     *
     * @param account 使用者帳戶聚合根
     * @return 帳戶查詢結果 DTO
     */
    public AccountGottenResult toGottenResult(Account account) {
        return new AccountGottenResult(
                account.id().value(),
                account.customerId(),
                account.ownerName(),
                account.balance(),
                account.status().name(),
                account.createdAt(),
                account.updatedAt()
        );
    }
}
