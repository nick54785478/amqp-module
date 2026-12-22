package com.example.amqp.presentation.controller;

import com.example.amqp.application.contract.dto.TransferGottenResult;
import com.example.amqp.application.port.in.GetTransferUseCase;
import com.example.amqp.application.port.in.RequestTransferUseCase;
import com.example.amqp.presentation.assembler.TransferResourceAssembler;
import com.example.amqp.presentation.resource.in.RequestTransferResource;
import com.example.amqp.presentation.resource.out.TransferRetrievedResource;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 轉帳 SAGA REST 控制器（Presentation Layer）。
 */
@RestController
@RequestMapping("/api/transfers")
@Tag(name = "Transfer SAGA", description = "精簡帳戶轉帳 SAGA 範例端點（發起轉帳並查詢 AMQP 1.0 非同步執行結果）")
public class TransferController {

    private final RequestTransferUseCase requestTransferUseCase;
    private final GetTransferUseCase getTransferUseCase;
    private final TransferResourceAssembler assembler;

    public TransferController(
            RequestTransferUseCase requestTransferUseCase,
            GetTransferUseCase getTransferUseCase,
            TransferResourceAssembler assembler) {
        this.requestTransferUseCase = requestTransferUseCase;
        this.getTransferUseCase = getTransferUseCase;
        this.assembler = assembler;
    }

    @PostMapping
    @Operation(summary = "發起帳戶轉帳", description = "建立 PENDING 轉帳並發布 TransferRequestedEvent 啟動 AMQP 1.0 SAGA")
    public ResponseEntity<TransferRetrievedResource> request(@RequestBody RequestTransferResource resource) {
        TransferGottenResult result = requestTransferUseCase.request(assembler.toRequestCommand(resource));
        return ResponseEntity.status(HttpStatus.CREATED).body(assembler.toRetrievedResource(result));
    }

    @GetMapping("/{transferId}")
    @Operation(summary = "查詢轉帳狀態", description = "查詢轉帳最終狀態（COMPLETED / FAILED）與扣款／入帳追蹤單號")
    public ResponseEntity<TransferRetrievedResource> get(@PathVariable String transferId) {
        TransferGottenResult result = getTransferUseCase.get(assembler.toGetQuery(transferId));
        return ResponseEntity.ok(assembler.toRetrievedResource(result));
    }
}
