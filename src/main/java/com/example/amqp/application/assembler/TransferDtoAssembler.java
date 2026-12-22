package com.example.amqp.application.assembler;

import com.example.amqp.application.contract.dto.TransferGottenResult;
import com.example.amqp.domain.transfer.aggregate.root.Transfer;

/**
 * 轉帳應用層 DTO 組裝器（Assembler）。
 */
public class TransferDtoAssembler {

    public TransferGottenResult toGottenResult(Transfer transfer) {
        return new TransferGottenResult(
                transfer.id().value(),
                transfer.sagaId().value(),
                transfer.fromCustomerId(),
                transfer.toCustomerId(),
                transfer.amount(),
                transfer.status().name(),
                transfer.debitTransactionId(),
                transfer.creditTransactionId(),
                transfer.failureReason(),
                transfer.createdAt(),
                transfer.updatedAt()
        );
    }
}
