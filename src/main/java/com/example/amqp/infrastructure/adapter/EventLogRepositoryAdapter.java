package com.example.amqp.infrastructure.adapter;

import com.example.amqp.application.contract.dto.EventLogSearchedView;
import com.example.amqp.application.port.out.EventLogRepositoryPort;
import com.example.amqp.infrastructure.persistence.eventlog.entity.EventLogEntity;
import com.example.amqp.infrastructure.persistence.eventlog.repository.EventLogJpaRepository;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 領域事件歷程查詢適配器（package-private Outbound Adapter）。
 */
@Component
class EventLogRepositoryAdapter implements EventLogRepositoryPort {

    private final EventLogJpaRepository eventLogJpaRepository;

    EventLogRepositoryAdapter(EventLogJpaRepository eventLogJpaRepository) {
        this.eventLogJpaRepository = eventLogJpaRepository;
    }

    @Override
    public List<EventLogSearchedView> findAll() {
        return eventLogJpaRepository.findAllByOrderByIdAsc().stream()
                .map(EventLogEntity::toView)
                .toList();
    }

    @Override
    public List<EventLogSearchedView> findByCorrelationId(String correlationId) {
        return eventLogJpaRepository.findByCorrelationIdOrderByIdAsc(correlationId).stream()
                .map(EventLogEntity::toView)
                .toList();
    }
}
