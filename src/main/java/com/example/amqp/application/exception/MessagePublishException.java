package com.example.amqp.application.exception;

/**
 * 訊息發布失敗例外。
 *
 * <p>當底層 AMQP 1.0 Broker 拒收（Rejected / Released）、確認逾時或傳輸異常時拋出，
 * 使上層微服務無需依賴底層 Qpid ProtonJ2 或 Spring AMQP 專屬異常型別。</p>
 */
public class MessagePublishException extends RuntimeException {

    private final String messageId;
    private final String destination;

    /**
     * 建立訊息發布失敗例外（無底層原因）。
     *
     * @param messageId   失敗訊息識別碼
     * @param destination 目標 AMQP 1.0 位址
     * @param message     錯誤說明
     */
    public MessagePublishException(String messageId, String destination, String message) {
        super(message);
        this.messageId = messageId;
        this.destination = destination;
    }

    /**
     * 建立訊息發布失敗例外（含底層原因）。
     *
     * @param messageId   失敗訊息識別碼
     * @param destination 目標 AMQP 1.0 位址
     * @param message     錯誤說明
     * @param cause       底層觸發異常
     */
    public MessagePublishException(String messageId, String destination, String message, Throwable cause) {
        super(message, cause);
        this.messageId = messageId;
        this.destination = destination;
    }

    /**
     * 取得發布失敗的訊息識別碼。
     *
     * @return 訊息識別碼
     */
    public String getMessageId() {
        return messageId;
    }

    /**
     * 取得發布失敗的目標位址。
     *
     * @return 目標 AMQP 1.0 位址
     */
    public String getDestination() {
        return destination;
    }
}
