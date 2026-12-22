package com.example.amqp.presentation.assembler;

import com.example.amqp.application.contract.command.CompleteTransferCommand;
import com.example.amqp.application.contract.command.CompleteTransferCompensationCommand;
import com.example.amqp.application.contract.command.CreditAccountCommand;
import com.example.amqp.application.contract.command.DebitAccountCommand;
import com.example.amqp.application.contract.command.FailTransferBeforeDebitCommand;
import com.example.amqp.application.contract.command.MarkTransferDebitedCommand;
import com.example.amqp.application.contract.command.RefundAccountCommand;
import com.example.amqp.application.contract.command.StartTransferCompensationCommand;
import com.example.amqp.application.exception.InvalidMessageCommandException;
import com.example.amqp.presentation.resource.in.ReceiveInboundEventResource;

import java.util.Map;

/**
 * 轉帳 SAGA AMQP 1.0 事件入站防腐層組裝器（Presentation Layer / Anti-Corruption Layer Assembler）。
 *
 * <p>負責將來自 AMQP 1.0 佇列的通用入站載體 {@link ReceiveInboundEventResource}（Map 型別酬載），
 * 依事件語意嚴格驗證必要欄位並轉換為各 {@code UseCase} 所需的強型別應用層 {@code Command}，
 * 避免訊息序列化格式與鍵名結構滲透至應用層或領域層。</p>
 */
public class SagaEventResourceAssembler {

    /**
     * 將 {@code TransferRequestedEvent} 入站事件轉換為轉出帳戶扣款命令。
     *
     * @param resource 入站 AMQP 1.0 事件載體（須含 {@code transferId}、{@code sagaId}、{@code fromCustomerId}、{@code amount}）
     * @return 帳戶扣款命令 {@link DebitAccountCommand}
     * @throws InvalidMessageCommandException 當酬載缺失或必要欄位格式無效時拋出
     */
    public DebitAccountCommand toDebitAccountCommand(ReceiveInboundEventResource resource) {
        Map<String, Object> payload = requirePayload(resource);
        return new DebitAccountCommand(
                requireString(payload, "transferId"),
                requireString(payload, "sagaId"),
                requireString(payload, "fromCustomerId"),
                requireLong(payload, "amount")
        );
    }

    /**
     * 將 {@code TransferDebitedEvent} 入站事件轉換為轉入帳戶入帳命令。
     *
     * @param resource 入站 AMQP 1.0 事件載體（須含 {@code transferId}、{@code sagaId}、{@code toCustomerId}、{@code amount}）
     * @return 帳戶入帳命令 {@link CreditAccountCommand}
     * @throws InvalidMessageCommandException 當酬載缺失或必要欄位格式無效時拋出
     */
    public CreditAccountCommand toCreditAccountCommand(ReceiveInboundEventResource resource) {
        Map<String, Object> payload = requirePayload(resource);
        return new CreditAccountCommand(
                requireString(payload, "transferId"),
                requireString(payload, "sagaId"),
                requireString(payload, "toCustomerId"),
                requireLong(payload, "amount")
        );
    }

    /**
     * 將 {@code TransferCompensationStartedEvent} 入站事件轉換為原轉出帳戶補償退款命令。
     *
     * @param resource 入站 AMQP 1.0 事件載體（須含 {@code transferId}、{@code sagaId}、{@code fromCustomerId}）
     * @return 帳戶退款命令 {@link RefundAccountCommand}
     * @throws InvalidMessageCommandException 當酬載缺失或必要欄位為空白時拋出
     */
    public RefundAccountCommand toRefundAccountCommand(ReceiveInboundEventResource resource) {
        Map<String, Object> payload = requirePayload(resource);
        return new RefundAccountCommand(
                requireString(payload, "transferId"),
                requireString(payload, "sagaId"),
                requireString(payload, "fromCustomerId")
        );
    }

    /**
     * 將 {@code AccountDebitedEvent} 入站回覆事件轉換為標記轉帳已扣款命令。
     *
     * @param resource 入站 AMQP 1.0 事件載體（須含 {@code transferId}、{@code transactionId}）
     * @return 推進轉帳至已扣款狀態命令 {@link MarkTransferDebitedCommand}
     * @throws InvalidMessageCommandException 當酬載缺失或必要欄位為空白時拋出
     */
    public MarkTransferDebitedCommand toMarkTransferDebitedCommand(ReceiveInboundEventResource resource) {
        Map<String, Object> payload = requirePayload(resource);
        return new MarkTransferDebitedCommand(
                requireString(payload, "transferId"),
                requireString(payload, "transactionId")
        );
    }

    /**
     * 將 {@code AccountDebitFailedEvent} 入站回覆事件轉換為扣款前快速失敗命令。
     *
     * @param resource 入站 AMQP 1.0 事件載體（須含 {@code transferId}、{@code reason}）
     * @return 扣款前失敗收斂命令 {@link FailTransferBeforeDebitCommand}
     * @throws InvalidMessageCommandException 當酬載缺失或必要欄位為空白時拋出
     */
    public FailTransferBeforeDebitCommand toFailBeforeDebitCommand(ReceiveInboundEventResource resource) {
        Map<String, Object> payload = requirePayload(resource);
        return new FailTransferBeforeDebitCommand(
                requireString(payload, "transferId"),
                requireString(payload, "reason")
        );
    }

    /**
     * 將 {@code AccountCreditedEvent} 入站回覆事件轉換為完成轉帳命令。
     *
     * @param resource 入站 AMQP 1.0 事件載體（須含 {@code transferId}、{@code transactionId}）
     * @return 完成轉帳命令 {@link CompleteTransferCommand}
     * @throws InvalidMessageCommandException 當酬載缺失或必要欄位為空白時拋出
     */
    public CompleteTransferCommand toCompleteTransferCommand(ReceiveInboundEventResource resource) {
        Map<String, Object> payload = requirePayload(resource);
        return new CompleteTransferCommand(
                requireString(payload, "transferId"),
                requireString(payload, "transactionId")
        );
    }

    /**
     * 將 {@code AccountCreditFailedEvent} 入站回覆事件轉換為啟動轉帳補償命令。
     *
     * @param resource 入站 AMQP 1.0 事件載體（須含 {@code transferId}、{@code reason}）
     * @return 啟動補償命令 {@link StartTransferCompensationCommand}
     * @throws InvalidMessageCommandException 當酬載缺失或必要欄位為空白時拋出
     */
    public StartTransferCompensationCommand toStartCompensationCommand(ReceiveInboundEventResource resource) {
        Map<String, Object> payload = requirePayload(resource);
        return new StartTransferCompensationCommand(
                requireString(payload, "transferId"),
                requireString(payload, "reason")
        );
    }

    /**
     * 將 {@code AccountRefundedEvent} 入站回覆事件轉換為完成退款補償命令。
     *
     * @param resource 入站 AMQP 1.0 事件載體（須含 {@code transferId}）
     * @return 完成補償收斂命令 {@link CompleteTransferCompensationCommand}
     * @throws InvalidMessageCommandException 當酬載缺失或 {@code transferId} 為空白時拋出
     */
    public CompleteTransferCompensationCommand toCompleteCompensationCommand(ReceiveInboundEventResource resource) {
        Map<String, Object> payload = requirePayload(resource);
        return new CompleteTransferCompensationCommand(requireString(payload, "transferId"));
    }

    /**
     * 確認入站事件載體與其內部業務酬載 Map 皆非空。
     *
     * @param resource 入站事件載體
     * @return 非空業務酬載 Map
     * @throws InvalidMessageCommandException 當載體或酬載為 {@code null} 時拋出
     */
    private Map<String, Object> requirePayload(ReceiveInboundEventResource resource) {
        if (resource == null || resource.payload() == null) {
            throw new InvalidMessageCommandException("Received SAGA AMQP resource without payload");
        }
        return resource.payload();
    }

    /**
     * 自業務酬載 Map 擷取必填非空白字串欄位。
     *
     * @param payload 業務酬載 Map
     * @param key     欄位鍵名
     * @return 非空白字串值
     * @throws InvalidMessageCommandException 當欄位缺失或為空白字串時拋出
     */
    private String requireString(Map<String, Object> payload, String key) {
        Object value = payload.get(key);
        if (value == null || value.toString().isBlank()) {
            throw new InvalidMessageCommandException("Missing required SAGA payload field: " + key);
        }
        return value.toString();
    }

    /**
     * 自業務酬載 Map 擷取必填長整數數值欄位（相容 Jackson 反序列化之 {@link Integer} / {@link Long} 等 {@link Number} 子類）。
     *
     * @param payload 業務酬載 Map
     * @param key     欄位鍵名
     * @return 長整數數值
     * @throws InvalidMessageCommandException 當欄位缺失或非數值型別時拋出
     */
    private long requireLong(Map<String, Object> payload, String key) {
        Object value = payload.get(key);
        if (value instanceof Number number) {
            return number.longValue();
        }
        throw new InvalidMessageCommandException("Missing or non-numeric SAGA payload long field: " + key);
    }
}
