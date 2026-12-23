package com.example.amqp.application.assembler;

import com.example.amqp.application.contract.dto.DlqTestGottenResult;
import com.example.amqp.application.contract.dto.MessagePublishedResult;

/**
 * DLQ 測試應用層 DTO 組裝器（Application Layer Assembler）。
 *
 * <p>負責將訊息發布結果與測試參數組裝為 {@link DlqTestGottenResult}，
 * 遵循單一職責原則，確保 DTO 維持純資料載體。</p>
 */
public class DlqTestDtoAssembler {

    /**
     * 將底層訊息發布結果與測試設定組裝為 DLQ 測試結果 DTO。
     *
     * @param publishedResult 訊息發布結果 DTO
     * @param failureMode     正規化後之模擬失敗模式
     * @param reason          生效之模擬失敗原因
     * @return {@link DlqTestGottenResult}
     */
    public DlqTestGottenResult toGottenResult(
            MessagePublishedResult publishedResult,
            String failureMode,
            String reason) {
        return new DlqTestGottenResult(
                publishedResult.messageId(),
                publishedResult.correlationId(),
                publishedResult.destination(),
                failureMode,
                reason,
                publishedResult.publishedAt()
        );
    }
}
