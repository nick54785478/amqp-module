package com.example.amqp.application.port.out;

import com.example.amqp.domain.account.aggregate.root.Account;

import java.util.Optional;

/**
 * 使用者帳戶持久化儲存庫出站埠（Outbound Port：{@code N + Repository + Port}）。
 *
 * <p>位於應用層 {@code port/out/}，定義應用服務對基礎設施層（{@code AccountRepositoryAdapter}）
 * 提出之持久化與領域事件派發合約；僅接收並回傳純 Java 領域聚合根 {@link Account}，嚴禁暴露 JPA 實體。</p>
 */
public interface AccountRepositoryPort {

    /**
     * 儲存使用者帳戶聚合根，於當前資料庫交易內記錄 {@code event_logs} 歷程，
     * 並排程於交易提交（{@code AFTER_COMMIT}）後透過 AMQP 1.0 自動發布聚合根累積之領域事件。
     *
     * @param account 待儲存的使用者帳戶聚合根
     * @return 持久化後包含最新樂觀鎖版本號之 {@link Account} 聚合根
     */
    Account save(Account account);

    /**
     * 依客戶唯一識別碼查詢並還原使用者帳戶聚合根（包含其歷史轉帳明細）。
     *
     * @param customerId 客戶識別碼
     * @return 對應之 {@link Account} 聚合根（若不存在則為 {@link Optional#empty()}）
     */
    Optional<Account> findByCustomerId(String customerId);
}
