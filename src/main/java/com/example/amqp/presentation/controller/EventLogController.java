package com.example.amqp.presentation.controller;

import com.example.amqp.application.contract.dto.EventLogSearchedView;
import com.example.amqp.application.port.in.ListEventLogsUseCase;
import com.example.amqp.presentation.assembler.EventLogResourceAssembler;
import com.example.amqp.presentation.resource.out.EventLogRetrievedResource;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * 領域事件歷程查詢 REST 控制器（Presentation Layer）。
 *
 * <p>提供於 Swagger UI 直接檢視 H2 {@code event_logs} 資料表中所有領域事件時間軸、
 * 關聯追蹤識別碼、路由位址、優先級與完整 Payload JSON。</p>
 */
@RestController
@RequestMapping("/api/event-logs")
@Tag(name = "Event Log", description = "查詢領域事件歷程表（event_logs）時間軸與追蹤軌跡")
public class EventLogController {

    private final ListEventLogsUseCase listEventLogsUseCase;
    private final EventLogResourceAssembler assembler;

    public EventLogController(
            ListEventLogsUseCase listEventLogsUseCase,
            EventLogResourceAssembler assembler) {
        this.listEventLogsUseCase = listEventLogsUseCase;
        this.assembler = assembler;
    }

    @GetMapping
    @Operation(summary = "查詢全系統領域事件歷程", description = "依自增序號遞增回傳 event_logs 內全部事件紀錄")
    public ResponseEntity<List<EventLogRetrievedResource>> listAll() {
        List<EventLogSearchedView> views = listEventLogsUseCase.list(assembler.toListAllQuery());
        return ResponseEntity.ok(assembler.toRetrievedResources(views));
    }

    @GetMapping("/correlation/{correlationId}")
    @Operation(summary = "依 correlationId 查詢單一流程事件時間軸", description = "回傳同一關聯追蹤編號下所有跨聚合事件軌跡")
    public ResponseEntity<List<EventLogRetrievedResource>> listByCorrelationId(@PathVariable String correlationId) {
        List<EventLogSearchedView> views = listEventLogsUseCase.list(assembler.toListByCorrelationIdQuery(correlationId));
        return ResponseEntity.ok(assembler.toRetrievedResources(views));
    }
}
