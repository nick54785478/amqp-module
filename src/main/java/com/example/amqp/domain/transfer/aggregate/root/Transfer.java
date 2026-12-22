package com.example.amqp.domain.transfer.aggregate.root;

import com.example.amqp.domain.shared.event.DomainEvent;
import com.example.amqp.domain.transfer.aggregate.vo.SagaId;
import com.example.amqp.domain.transfer.aggregate.vo.TransferId;
import com.example.amqp.domain.transfer.aggregate.vo.TransferStatus;
import com.example.amqp.domain.transfer.event.TransferCompensationStartedEvent;
import com.example.amqp.domain.transfer.event.TransferCompletedEvent;
import com.example.amqp.domain.transfer.event.TransferDebitedEvent;
import com.example.amqp.domain.transfer.event.TransferFailedEvent;
import com.example.amqp.domain.transfer.event.TransferRequestedEvent;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;
import com.example.amqp.domain.transfer.exception.InvalidTransferStateException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * 轉帳聚合根（Aggregate Root，純 Java、零框架、零 Lombok）。
 *
 * <p>封裝精簡的兩步 SAGA 狀態機（正向：{@code PENDING -> DEBITED -> COMPLETED}；
 * 扣款前失敗：{@code PENDING -> FAILED}；入帳失敗補償：{@code DEBITED -> COMPENSATING -> FAILED}），
 * 展示 AMQP 1.0 領域事件驅動與高優先級補償退款流程。</p>
 */
public final class Transfer {

    private final TransferId id;
    private final SagaId sagaId;
    private final String fromCustomerId;
    private final String toCustomerId;
    private final long amount;
    private final Instant createdAt;
    private TransferStatus status;
    private String debitTransactionId;
    private String creditTransactionId;
    private String failureReason;
    private Instant updatedAt;
    private Long version;
    private final List<DomainEvent> domainEvents = new ArrayList<>();

    /**
     * 內部建構子：驗證轉帳聚合根不變量（包含禁止同帳戶自轉與金額須大於 0）並初始化所有欄位
     * （僅供靜態工廠方法發起或還原使用）。
     *
     * @param id                  轉帳識別碼（不可為 {@code null}）
     * @param sagaId              SAGA 追蹤識別碼（不可為 {@code null}）
     * @param fromCustomerId      轉出客戶識別碼（不可為空白，且不可與 {@code toCustomerId} 相同）
     * @param toCustomerId        轉入客戶識別碼（不可為空白）
     * @param amount              轉帳金額（必須大於 0）
     * @param status              轉帳狀態（不可為 {@code null}）
     * @param debitTransactionId  扣款交易明細識別碼（尚未扣款時為 {@code null}）
     * @param creditTransactionId 入帳交易明細識別碼（尚未入帳時為 {@code null}）
     * @param failureReason       失敗原因說明（未失敗時為 {@code null}）
     * @param createdAt           建立時間（UTC，若為 {@code null} 則帶入當下時間）
     * @param updatedAt           最後更新時間（UTC，若為 {@code null} 則沿用 {@code createdAt}）
     * @param version             樂觀鎖版本號（新建尚未落表時為 {@code null}）
     * @throws InvalidTransferException 當任一領域不變量檢核失敗時拋出
     */
    private Transfer(
            TransferId id,
            SagaId sagaId,
            String fromCustomerId,
            String toCustomerId,
            long amount,
            TransferStatus status,
            String debitTransactionId,
            String creditTransactionId,
            String failureReason,
            Instant createdAt,
            Instant updatedAt,
            Long version) {
        if (id == null) {
            throw new InvalidTransferException("TransferId must not be null");
        }
        if (sagaId == null) {
            throw new InvalidTransferException("SagaId must not be null");
        }
        if (fromCustomerId == null || fromCustomerId.isBlank()) {
            throw new InvalidTransferException("fromCustomerId must not be null or blank");
        }
        if (toCustomerId == null || toCustomerId.isBlank()) {
            throw new InvalidTransferException("toCustomerId must not be null or blank");
        }
        String normalizedFrom = fromCustomerId.trim();
        String normalizedTo = toCustomerId.trim();
        if (normalizedFrom.equals(normalizedTo)) {
            throw new InvalidTransferException("fromCustomerId and toCustomerId must not be the same");
        }
        if (amount <= 0) {
            throw new InvalidTransferException("transfer amount must be greater than 0");
        }
        if (status == null) {
            throw new InvalidTransferException("TransferStatus must not be null");
        }
        this.id = id;
        this.sagaId = sagaId;
        this.fromCustomerId = normalizedFrom;
        this.toCustomerId = normalizedTo;
        this.amount = amount;
        this.status = status;
        this.debitTransactionId = debitTransactionId;
        this.creditTransactionId = creditTransactionId;
        this.failureReason = failureReason;
        this.createdAt = (createdAt == null) ? Instant.now() : createdAt;
        this.updatedAt = (updatedAt == null) ? this.createdAt : updatedAt;
        this.version = version;
    }

    /**
     * 發起新轉帳並啟動 SAGA（初始狀態為 {@link TransferStatus#PENDING}），同時註冊 {@link TransferRequestedEvent}。
     *
     * @param fromCustomerId 轉出客戶識別碼（不可為空白，且不可與 {@code toCustomerId} 相同）
     * @param toCustomerId   轉入客戶識別碼（不可為空白）
     * @param amount         轉帳金額（必須大於 0）
     * @return 新建立之 {@link Transfer} 聚合根
     * @throws InvalidTransferException 當輸入參數違反領域不變量（例如同帳戶自轉或金額小於等於 0）時拋出
     */
    public static Transfer request(String fromCustomerId, String toCustomerId, long amount) {
        TransferId id = TransferId.generate();
        SagaId sagaId = SagaId.generate();
        Instant now = Instant.now();
        Transfer transfer = new Transfer(
                id,
                sagaId,
                fromCustomerId,
                toCustomerId,
                amount,
                TransferStatus.PENDING,
                null,
                null,
                null,
                now,
                now,
                null
        );
        transfer.domainEvents.add(new TransferRequestedEvent(
                UUID.randomUUID().toString(),
                transfer.id.value(),
                transfer.sagaId.value(),
                transfer.fromCustomerId,
                transfer.toCustomerId,
                transfer.amount,
                now
        ));
        return transfer;
    }

    /**
     * 從持久化資料還原既有轉帳聚合根（不觸發新領域事件）。
     *
     * @param id                  轉帳識別碼
     * @param sagaId              SAGA 追蹤識別碼
     * @param fromCustomerId      轉出客戶識別碼
     * @param toCustomerId        轉入客戶識別碼
     * @param amount              轉帳金額
     * @param status              目前狀態
     * @param debitTransactionId  扣款交易明細識別碼（尚未扣款時為 {@code null}）
     * @param creditTransactionId 入帳交易明細識別碼（尚未入帳時為 {@code null}）
     * @param failureReason       失敗原因說明（未失敗時為 {@code null}）
     * @param createdAt           建立時間（UTC）
     * @param updatedAt           最後更新時間（UTC）
     * @param version             樂觀鎖版本號（可為 {@code null}）
     * @return 還原後之 {@link Transfer} 聚合根
     * @throws InvalidTransferException 當任一領域不變量檢核失敗時拋出
     */
    public static Transfer reconstitute(
            TransferId id,
            SagaId sagaId,
            String fromCustomerId,
            String toCustomerId,
            long amount,
            TransferStatus status,
            String debitTransactionId,
            String creditTransactionId,
            String failureReason,
            Instant createdAt,
            Instant updatedAt,
            Long version) {
        return new Transfer(
                id,
                sagaId,
                fromCustomerId,
                toCustomerId,
                amount,
                status,
                debitTransactionId,
                creditTransactionId,
                failureReason,
                createdAt,
                updatedAt,
                version
        );
    }

    /**
     * SAGA 正向步驟 1：記錄轉出帳戶已扣款成功，狀態由 {@link TransferStatus#PENDING} 推進至
     * {@link TransferStatus#DEBITED} 並註冊 {@link TransferDebitedEvent}。
     *
     * <p>若重複收到相同 {@code debitTransactionId} 且狀態已為 {@code DEBITED}，則採冪等忽略。</p>
     *
     * @param debitTransactionId 轉出帳戶端回報之扣款交易明細識別碼
     * @throws InvalidTransferException      當 {@code debitTransactionId} 為空白時拋出
     * @throws InvalidTransferStateException 當目前狀態非 {@link TransferStatus#PENDING} 時拋出
     */
    public void markSourceDebited(String debitTransactionId) {
        if (debitTransactionId == null || debitTransactionId.isBlank()) {
            throw new InvalidTransferException("debitTransactionId must not be null or blank");
        }
        String normalized = debitTransactionId.trim();
        if (this.status == TransferStatus.DEBITED && normalized.equals(this.debitTransactionId)) {
            return;
        }
        requireStatus(TransferStatus.PENDING, "markSourceDebited");
        Instant now = Instant.now();
        this.debitTransactionId = normalized;
        this.status = TransferStatus.DEBITED;
        this.updatedAt = now;
        this.domainEvents.add(new TransferDebitedEvent(
                UUID.randomUUID().toString(),
                this.id.value(),
                this.sagaId.value(),
                this.toCustomerId,
                this.debitTransactionId,
                this.amount,
                now
        ));
    }

    /**
     * SAGA 正向終點：記錄轉入帳戶已入帳成功，狀態由 {@link TransferStatus#DEBITED} 推進至
     * {@link TransferStatus#COMPLETED} 並註冊 {@link TransferCompletedEvent}。
     *
     * <p>若重複收到相同 {@code creditTransactionId} 且狀態已為 {@code COMPLETED}，則採冪等忽略。</p>
     *
     * @param creditTransactionId 轉入帳戶端回報之入帳交易明細識別碼
     * @throws InvalidTransferException      當 {@code creditTransactionId} 為空白時拋出
     * @throws InvalidTransferStateException 當目前狀態非 {@link TransferStatus#DEBITED} 時拋出
     */
    public void complete(String creditTransactionId) {
        if (creditTransactionId == null || creditTransactionId.isBlank()) {
            throw new InvalidTransferException("creditTransactionId must not be null or blank");
        }
        String normalized = creditTransactionId.trim();
        if (this.status == TransferStatus.COMPLETED && normalized.equals(this.creditTransactionId)) {
            return;
        }
        requireStatus(TransferStatus.DEBITED, "complete");
        Instant now = Instant.now();
        this.creditTransactionId = normalized;
        this.status = TransferStatus.COMPLETED;
        this.updatedAt = now;
        this.domainEvents.add(new TransferCompletedEvent(
                UUID.randomUUID().toString(),
                this.id.value(),
                this.sagaId.value(),
                this.creditTransactionId,
                now
        ));
    }

    /**
     * 扣款前即失敗（例如轉出帳戶餘額不足或凍結）：無須補償，狀態由 {@link TransferStatus#PENDING}
     * 直接收斂為 {@link TransferStatus#FAILED} 並註冊 {@link TransferFailedEvent}。
     *
     * <p>若狀態已為 {@code FAILED} 則採冪等忽略。</p>
     *
     * @param reason 扣款失敗原因說明
     * @throws InvalidTransferException      當 {@code reason} 為空白時拋出
     * @throws InvalidTransferStateException 當目前狀態非 {@link TransferStatus#PENDING} 時拋出
     */
    public void failBeforeDebit(String reason) {
        if (reason == null || reason.isBlank()) {
            throw new InvalidTransferException("failure reason must not be null or blank");
        }
        if (this.status == TransferStatus.FAILED) {
            return;
        }
        requireStatus(TransferStatus.PENDING, "failBeforeDebit");
        Instant now = Instant.now();
        this.failureReason = reason.trim();
        this.status = TransferStatus.FAILED;
        this.updatedAt = now;
        this.domainEvents.add(new TransferFailedEvent(
                UUID.randomUUID().toString(),
                this.id.value(),
                this.sagaId.value(),
                this.failureReason,
                now
        ));
    }

    /**
     * SAGA 補償起點：轉入帳戶入帳失敗（例如帳戶凍結），狀態由 {@link TransferStatus#DEBITED}
     * 轉為 {@link TransferStatus#COMPENSATING}，並註冊高優先級 {@link TransferCompensationStartedEvent}
     * 通知原轉出帳戶執行補償退款。
     *
     * <p>若狀態已為 {@code COMPENSATING} 或 {@code FAILED} 則採冪等忽略。</p>
     *
     * @param reason 入帳失敗原因說明
     * @throws InvalidTransferException      當 {@code reason} 為空白時拋出
     * @throws InvalidTransferStateException 當目前狀態非 {@link TransferStatus#DEBITED} 時拋出
     */
    public void startCompensation(String reason) {
        if (reason == null || reason.isBlank()) {
            throw new InvalidTransferException("failure reason must not be null or blank");
        }
        if (this.status == TransferStatus.COMPENSATING || this.status == TransferStatus.FAILED) {
            return;
        }
        requireStatus(TransferStatus.DEBITED, "startCompensation");
        Instant now = Instant.now();
        this.failureReason = reason.trim();
        this.status = TransferStatus.COMPENSATING;
        this.updatedAt = now;
        this.domainEvents.add(new TransferCompensationStartedEvent(
                UUID.randomUUID().toString(),
                this.id.value(),
                this.sagaId.value(),
                this.fromCustomerId,
                this.debitTransactionId,
                this.amount,
                this.failureReason,
                now
        ));
    }

    /**
     * SAGA 補償終點：原轉出帳戶已確認完成退款，狀態由 {@link TransferStatus#COMPENSATING}
     * 收斂為最終態 {@link TransferStatus#FAILED} 並註冊 {@link TransferFailedEvent}。
     *
     * <p>若狀態已為 {@code FAILED} 則採冪等忽略。</p>
     *
     * @throws InvalidTransferStateException 當目前狀態非 {@link TransferStatus#COMPENSATING} 時拋出
     */
    public void completeCompensation() {
        if (this.status == TransferStatus.FAILED) {
            return;
        }
        requireStatus(TransferStatus.COMPENSATING, "completeCompensation");
        Instant now = Instant.now();
        this.status = TransferStatus.FAILED;
        this.updatedAt = now;
        this.domainEvents.add(new TransferFailedEvent(
                UUID.randomUUID().toString(),
                this.id.value(),
                this.sagaId.value(),
                this.failureReason,
                now
        ));
    }

    /**
     * 取出並清空目前聚合根累積的待發布領域事件清單。
     *
     * @return 不可變之待發布 {@link DomainEvent} 快照清單
     */
    public List<DomainEvent> pullDomainEvents() {
        List<DomainEvent> snapshot = List.copyOf(this.domainEvents);
        this.domainEvents.clear();
        return snapshot;
    }

    /**
     * 檢查目前轉帳狀態是否符合指定動作的前置狀態要求，不符時拋出狀態機衝突例外。
     *
     * @param expected 預期的前置狀態
     * @param action   欲執行之領域動作名稱（用於組合診斷訊息）
     * @throws InvalidTransferStateException 當目前狀態不等於 {@code expected} 時拋出
     */
    private void requireStatus(TransferStatus expected, String action) {
        if (this.status != expected) {
            throw new InvalidTransferStateException(
                    "Cannot execute " + action + " when transfer status is " + this.status
                            + " (expected " + expected + ")");
        }
    }

    /**
     * 取得轉帳唯一識別碼。
     *
     * @return {@link TransferId}
     */
    public TransferId id() {
        return id;
    }

    /**
     * 取得本次轉帳對應之 SAGA 關聯追蹤識別碼。
     *
     * @return {@link SagaId}
     */
    public SagaId sagaId() {
        return sagaId;
    }

    /**
     * 取得轉出客戶識別碼。
     *
     * @return 轉出客戶識別碼
     */
    public String fromCustomerId() {
        return fromCustomerId;
    }

    /**
     * 取得轉入客戶識別碼。
     *
     * @return 轉入客戶識別碼
     */
    public String toCustomerId() {
        return toCustomerId;
    }

    /**
     * 取得轉帳金額。
     *
     * @return 轉帳金額（正整數）
     */
    public long amount() {
        return amount;
    }

    /**
     * 取得目前轉帳 SAGA 生命週期狀態。
     *
     * @return {@link TransferStatus}
     */
    public TransferStatus status() {
        return status;
    }

    /**
     * 取得轉出帳戶扣款交易明細識別碼（尚未完成扣款時為 {@code null}）。
     *
     * @return 扣款交易明細識別碼
     */
    public String debitTransactionId() {
        return debitTransactionId;
    }

    /**
     * 取得轉入帳戶入帳交易明細識別碼（尚未完成入帳時為 {@code null}）。
     *
     * @return 入帳交易明細識別碼
     */
    public String creditTransactionId() {
        return creditTransactionId;
    }

    /**
     * 取得轉帳失敗或觸發補償之原因說明（未發生失敗時為 {@code null}）。
     *
     * @return 失敗原因說明
     */
    public String failureReason() {
        return failureReason;
    }

    /**
     * 取得轉帳單建立時間（UTC）。
     *
     * @return 建立時間
     */
    public Instant createdAt() {
        return createdAt;
    }

    /**
     * 取得轉帳單最後更新時間（UTC）。
     *
     * @return 最後更新時間
     */
    public Instant updatedAt() {
        return updatedAt;
    }

    /**
     * 取得持久化樂觀鎖版本號（新建尚未落表時為 {@code null}）。
     *
     * @return 樂觀鎖版本號
     */
    public Long version() {
        return version;
    }
}
