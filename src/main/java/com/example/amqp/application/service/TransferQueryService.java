package com.example.amqp.application.service;

import com.example.amqp.application.assembler.TransferDtoAssembler;
import com.example.amqp.application.contract.dto.TransferGottenResult;
import com.example.amqp.application.contract.query.GetTransferQuery;
import com.example.amqp.application.port.in.GetTransferUseCase;
import com.example.amqp.application.port.out.TransferRepositoryPort;
import com.example.amqp.domain.transfer.aggregate.root.Transfer;
import com.example.amqp.domain.transfer.aggregate.vo.TransferId;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;
import com.example.amqp.domain.transfer.exception.TransferNotFoundException;
import org.springframework.transaction.annotation.Transactional;

/**
 * 轉帳查詢應用服務（Application Layer / CQRS QueryService）。
 *
 * <p>實作 {@link GetTransferUseCase}，以唯讀交易（{@code readOnly = true}）查詢 {@link Transfer} 聚合根，
 * 並透過 {@link TransferDtoAssembler} 轉換為應用層查詢結果 {@link TransferGottenResult}。</p>
 */
@Transactional(readOnly = true)
public class TransferQueryService implements GetTransferUseCase {

    private final TransferRepositoryPort transferRepositoryPort;
    private final TransferDtoAssembler assembler;

    /**
     * 建立轉帳查詢應用服務。
     *
     * @param transferRepositoryPort 轉帳持久化查詢出站埠
     * @param assembler              轉帳領域模型至應用層 DTO 組裝器
     */
    public TransferQueryService(
            TransferRepositoryPort transferRepositoryPort,
            TransferDtoAssembler assembler) {
        this.transferRepositoryPort = transferRepositoryPort;
        this.assembler = assembler;
    }

    /**
     * 依轉帳唯一識別碼查詢單筆轉帳 SAGA 目前進度、交易明細編號與失敗原因。
     *
     * @param query 查詢轉帳 Query 物件（須提供非空白之 {@code transferId}）
     * @return 轉帳查詢結果 DTO
     * @throws InvalidTransferException  當查詢物件為 {@code null} 或 {@code transferId} 為空白時拋出
     * @throws TransferNotFoundException 當查無對應轉帳紀錄時拋出
     */
    @Override
    public TransferGottenResult get(GetTransferQuery query) {
        if (query == null) {
            throw new InvalidTransferException("GetTransferQuery must not be null");
        }
        TransferId transferId = TransferId.of(query.transferId());
        Transfer transfer = transferRepositoryPort.findById(transferId)
                .orElseThrow(() -> new TransferNotFoundException(transferId.value()));
        return assembler.toGottenResult(transfer);
    }
}
