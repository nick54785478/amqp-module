package com.example.amqp.infrastructure.adapter;

import com.example.amqp.application.port.out.AccountRepositoryPort;
import com.example.amqp.domain.account.aggregate.root.Account;
import com.example.amqp.infrastructure.messaging.publisher.DomainEventAmqpPublisher;
import com.example.amqp.infrastructure.persistence.account.entity.AccountEntity;
import com.example.amqp.infrastructure.persistence.account.repository.AccountJpaRepository;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * 使用者帳戶持久化與領域事件發布適配器（package-private Outbound Adapter）。
 */
@Component
class AccountRepositoryAdapter implements AccountRepositoryPort {

    private final AccountJpaRepository accountJpaRepository;
    private final DomainEventAmqpPublisher domainEventPublisher;

    AccountRepositoryAdapter(
            AccountJpaRepository accountJpaRepository,
            DomainEventAmqpPublisher domainEventPublisher) {
        this.accountJpaRepository = accountJpaRepository;
        this.domainEventPublisher = domainEventPublisher;
    }

    @Override
    public Account save(Account account) {
        AccountEntity persisted = accountJpaRepository.saveAndFlush(AccountEntity.fromDomain(account));
        domainEventPublisher.publishAfterCommit(account.pullDomainEvents());
        return persisted.toDomain();
    }

    @Override
    public Optional<Account> findByCustomerId(String customerId) {
        return accountJpaRepository.findByCustomerId(customerId)
                .map(AccountEntity::toDomain);
    }
}
