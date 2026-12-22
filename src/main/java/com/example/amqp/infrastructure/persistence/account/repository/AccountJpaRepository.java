package com.example.amqp.infrastructure.persistence.account.repository;

import com.example.amqp.infrastructure.persistence.account.entity.AccountEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;

/**
 * 使用者帳戶 Spring Data JPA 儲存庫。
 */
public interface AccountJpaRepository extends JpaRepository<AccountEntity, String> {

    /**
     * 依客戶識別碼查詢帳戶持久化實體。
     *
     * @param customerId 客戶識別碼
     * @return 對應之帳戶實體（若不存在則為空）
     */
    Optional<AccountEntity> findByCustomerId(String customerId);
}
