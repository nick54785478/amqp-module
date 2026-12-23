package com.example.amqp.presentation.assembler;

import com.example.amqp.application.contract.command.FailDlqTestCommand;
import com.example.amqp.application.contract.command.TriggerDlqTestCommand;
import com.example.amqp.application.contract.dto.DlqTestGottenResult;
import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;
import com.example.amqp.presentation.resource.in.TriggerDlqTestResource;
import com.example.amqp.presentation.resource.out.DlqTestTriggeredResource;

import java.util.Map;

/**
 * DLQ 測試表現層組裝器（Presentation Layer / Anti-Corruption Layer）。
 *
 * <p>負責表現層 REST Resource、AMQP 入站事件載體與應用層 Command / DTO 之間的雙向轉換，
 * 維持 Resource 物件為純資料載體。</p>
 */
public class DlqTestResourceAssembler {

    /**
     * 將 REST 觸發請求載體轉換為應用層 {@link TriggerDlqTestCommand}。
     *
     * @param resource REST 請求載體（可為 null，代表全採預設值）
     * @return {@link TriggerDlqTestCommand}
     */
    public TriggerDlqTestCommand toTriggerCommand(TriggerDlqTestResource resource) {
        if (resource == null) {
            return new TriggerDlqTestCommand(null, null, null);
        }
        return new TriggerDlqTestCommand(
                resource.failureMode(),
                resource.reason(),
                resource.correlationId()
        );
    }

    /**
     * 將 AMQP 入站測試訊息與標頭轉換為消費端模擬失敗命令 {@link FailDlqTestCommand}。
     *
     * @param resource          入站事件載體
     * @param headerFailureMode 來自 {@code x-dlq-failure-mode} 標頭之失敗模式（優先採用）
     * @return {@link FailDlqTestCommand}
     */
    public FailDlqTestCommand toFailCommand(ReceiveInboundEventResource resource, String headerFailureMode) {
        Map<String, Object> payload = resource != null ? resource.payload() : null;
        String effectiveMode = (headerFailureMode != null && !headerFailureMode.isBlank())
                ? headerFailureMode
                : extractString(payload, "failureMode");
        String reason = extractString(payload, "reason");
        return new FailDlqTestCommand(
                resource != null ? resource.id() : null,
                resource != null ? resource.correlationId() : null,
                effectiveMode,
                reason
        );
    }

    /**
     * 將應用層 {@link DlqTestGottenResult} 轉換為 REST 回應載體 {@link DlqTestTriggeredResource}。
     *
     * @param result 應用層發布結果 DTO
     * @return {@link DlqTestTriggeredResource}
     */
    public DlqTestTriggeredResource toTriggeredResource(DlqTestGottenResult result) {
        return new DlqTestTriggeredResource(
                result.messageId(),
                result.correlationId(),
                result.destination(),
                result.failureMode(),
                result.reason(),
                result.publishedAt()
        );
    }

    /**
     * 由入站事件酬載 Map 安全提取字串欄位。
     *
     * @param payload 事件酬載 Map
     * @param key     欄位鍵名
     * @return 欄位字串值；若不存在或為 null 則回傳 null
     */
    private static String extractString(Map<String, Object> payload, String key) {
        if (payload == null) {
            return null;
        }
        Object value = payload.get(key);
        return value != null ? String.valueOf(value) : null;
    }
}
