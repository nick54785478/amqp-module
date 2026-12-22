package com.example.amqp.infrastructure.persistence.transfer.repository;

import com.example.amqp.infrastructure.persistence.transfer.entity.TransferEntity;
import org.springframework.data.jpa.repository.JpaRepository;

/**
 * 轉帳 Spring Data JPA 儲存庫。
 */
public interface TransferJpaRepository extends JpaRepository<TransferEntity, String> {
}
