package com.example.amqp.presentation.advice;

import com.example.amqp.application.exception.InvalidMessageCommandException;
import com.example.amqp.application.exception.MessagePublishException;
import com.example.amqp.domain.account.exception.AccountNotFoundException;
import com.example.amqp.domain.account.exception.InvalidAccountException;
import com.example.amqp.domain.transfer.exception.InvalidTransferException;
import com.example.amqp.domain.transfer.exception.InvalidTransferStateException;
import com.example.amqp.domain.transfer.exception.TransferNotFoundException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * 表現層全域例外處理器（{@code presentation/advice/}）。
 *
 * <p>透過 {@link RestControllerAdvice} 攔截所有表現層請求所觸發之領域與應用層例外，
 * 統一轉換為符合 RFC 9457 標準的 {@link ProblemDetail} HTTP 回應，與各業務 Controller 職責明確分離。</p>
 */
@RestControllerAdvice
public class GlobalExceptionHandler {

    /**
     * 處理輸入參數或領域不變量違反例外，回傳 {@code 400 Bad Request}。
     *
     * @param ex 領域或應用層無效輸入例外
     * @return RFC 9457 {@link ProblemDetail}
     */
    @ExceptionHandler({
            InvalidTransferException.class,
            InvalidAccountException.class,
            InvalidMessageCommandException.class
    })
    public ProblemDetail handleBadRequest(RuntimeException ex) {
        ProblemDetail detail = ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, ex.getMessage());
        detail.setTitle("Invalid Request");
        return detail;
    }

    /**
     * 處理查無聚合資源例外，回傳 {@code 404 Not Found}。
     *
     * @param ex 資源不存在領域例外
     * @return RFC 9457 {@link ProblemDetail}
     */
    @ExceptionHandler({
            TransferNotFoundException.class,
            AccountNotFoundException.class
    })
    public ProblemDetail handleNotFound(RuntimeException ex) {
        ProblemDetail detail = ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
        detail.setTitle("Resource Not Found");
        return detail;
    }

    /**
     * 處理非法狀態轉換例外，回傳 {@code 409 Conflict}。
     *
     * @param ex 轉帳狀態機衝突例外
     * @return RFC 9457 {@link ProblemDetail}
     */
    @ExceptionHandler(InvalidTransferStateException.class)
    public ProblemDetail handleInvalidState(InvalidTransferStateException ex) {
        ProblemDetail detail = ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, ex.getMessage());
        detail.setTitle("Invalid Transfer State Transition");
        return detail;
    }

    /**
     * 處理 AMQP 1.0 訊息發布失敗或 Broker 確認逾時例外，回傳 {@code 503 Service Unavailable}。
     *
     * @param ex 訊息發布失敗例外
     * @return RFC 9457 {@link ProblemDetail}（若具訊息識別碼則附帶 {@code messageId} 屬性）
     */
    @ExceptionHandler(MessagePublishException.class)
    public ProblemDetail handlePublishFailure(MessagePublishException ex) {
        ProblemDetail detail = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, ex.getMessage());
        detail.setTitle("AMQP Publish Failed");
        if (ex.getMessageId() != null) {
            detail.setProperty("messageId", ex.getMessageId());
        }
        return detail;
    }
}
