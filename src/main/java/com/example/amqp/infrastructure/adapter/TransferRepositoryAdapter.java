package com.example.amqp.infrastructure.adapter;

import com.example.amqp.application.port.out.TransferRepositoryPort;
import com.example.amqp.domain.transfer.aggregate.root.Transfer;
import com.example.amqp.domain.transfer.aggregate.vo.TransferId;
import com.example.amqp.infrastructure.messaging.publisher.DomainEventAmqpPublisher;
import com.example.amqp.infrastructure.persistence.transfer.entity.TransferEntity;
import com.example.amqp.infrastructure.persistence.transfer.repository.TransferJpaRepository;
import org.springframework.stereotype.Component;

import java.util.Optional;

/**
 * 轉帳持久化與領域事件發布適配器（package-private Outbound Adapter）。
 */
@Component
class TransferRepositoryAdapter implements TransferRepositoryPort {

    private final TransferJpaRepository transferJpaRepository;
    private final DomainEventAmqpPublisher domainEventPublisher;

    TransferRepositoryAdapter(
            TransferJpaRepository transferJpaRepository,
            DomainEventAmqpPublisher domainEventPublisher) {
        this.transferJpaRepository = transferJpaRepository;
        this.domainEventPublisher = domainEventPublisher;
    }

    @Override
    public Transfer save(Transfer transfer) {
        TransferEntity persisted = transferJpaRepository.saveAndFlush(TransferEntity.fromDomain(transfer));
        domainEventPublisher.publishAfterCommit(transfer.pullDomainEvents());
        return persisted.toDomain();
    }

    @Override
    public Optional<Transfer> findById(TransferId transferId) {
        return transferJpaRepository.findById(transferId.value())
                .map(TransferEntity::toDomain);
    }
}
