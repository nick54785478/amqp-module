package com.example.amqp.infrastructure.persistence.eventlog.repository;

import com.example.amqp.infrastructure.persistence.eventlog.entity.EventLogEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.List;

/**
 * 領域事件歷程表 Spring Data JPA 儲存庫。
 */
public interface EventLogJpaRepository extends JpaRepository<EventLogEntity, Long> {

    /**
     * 依 {@code correlationId} 查詢單一關聯流程之完整事件歷程（依自增序號遞增排序）。
     *
     * @param correlationId 流程關聯追蹤識別碼
     * @return 依發生順序排列的事件實體清單
     */
    List<EventLogEntity> findByCorrelationIdOrderByIdAsc(String correlationId);

    /**
     * 查詢全系統所有領域事件歷程（依自增序號遞增排序）。
     *
     * @return 全部事件實體清單
     */
    List<EventLogEntity> findAllByOrderByIdAsc();
}
