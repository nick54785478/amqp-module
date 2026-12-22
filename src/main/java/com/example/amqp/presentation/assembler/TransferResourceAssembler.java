package com.example.amqp.presentation.assembler;

import com.example.amqp.application.contract.command.RequestTransferCommand;
import com.example.amqp.application.contract.dto.TransferGottenResult;
import com.example.amqp.application.contract.query.GetTransferQuery;
import com.example.amqp.presentation.resource.in.RequestTransferResource;
import com.example.amqp.presentation.resource.out.TransferRetrievedResource;

/**
 * 轉帳表現層組裝器（Presentation Layer / Anti-Corruption Layer Assembler）。
 *
 * <p>負責轉換轉帳 REST API 的請求載體（{@link RequestTransferResource}）與回應載體（{@link TransferRetrievedResource}），
 * 與應用層 {@link RequestTransferCommand}、{@link GetTransferQuery} 及 {@link TransferGottenResult} 解耦。</p>
 */
public class TransferResourceAssembler {

    /**
     * 將發起轉帳請求載體轉換為應用層轉帳命令。
     *
     * @param resource 發起轉帳請求載體（可為 {@code null}）
     * @return 發起轉帳命令；若輸入為 {@code null} 則回傳 {@code null}
     */
    public RequestTransferCommand toRequestCommand(RequestTransferResource resource) {
        if (resource == null) {
            return null;
        }
        return new RequestTransferCommand(resource.fromCustomerId(), resource.toCustomerId(), resource.amount());
    }

    /**
     * 將轉帳識別碼封裝為應用層查詢轉帳 Query 物件。
     *
     * @param transferId 欲查詢之轉帳唯一識別碼
     * @return 查詢轉帳 Query 物件
     */
    public GetTransferQuery toGetQuery(String transferId) {
        return new GetTransferQuery(transferId);
    }

    /**
     * 將應用層轉帳查詢結果轉換為對外回傳之表現層回應載體。
     *
     * @param result 應用層轉帳結果 DTO
     * @return 對外回應之 {@link TransferRetrievedResource}
     */
    public TransferRetrievedResource toRetrievedResource(TransferGottenResult result) {
        return new TransferRetrievedResource(
                result.transferId(),
                result.sagaId(),
                result.fromCustomerId(),
                result.toCustomerId(),
                result.amount(),
                result.status(),
                result.debitTransactionId(),
                result.creditTransactionId(),
                result.failureReason(),
                result.createdAt(),
                result.updatedAt()
        );
    }
}
