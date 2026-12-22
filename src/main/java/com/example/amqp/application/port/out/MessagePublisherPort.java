package com.example.amqp.application.port.out;

import com.example.amqp.application.contract.command.PublishMessageCommand;
import com.example.amqp.application.contract.dto.MessagePublishedResult;
import com.example.amqp.application.exception.InvalidMessageCommandException;
import com.example.amqp.application.exception.MessagePublishException;

import java.util.concurrent.CompletableFuture;

/**
 * 訊息發布輸出埠（Outbound Port）。
 *
 * <p>供引入本模組的微服務於應用層注入使用，提供與底層 AMQP 1.0 Broker 及框架完全解耦的訊息發布合約。
 * 傳參與回傳型別嚴格限定為純應用層 Command 與 DTO，不含任何技術相依物件。</p>
 */
public interface MessagePublisherPort {

    /**
     * 同步發布訊息並於限定逾時內等待 AMQP 1.0 Broker 完成 Settlement 確認。
     *
     * @param command 發布訊息命令
     * @return 訊息已發布結果 DTO
     * @throws InvalidMessageCommandException 當命令或必填欄位無效時拋出
     * @throws MessagePublishException        當 Broker 拒收、確認逾時或傳輸失敗時拋出
     */
    MessagePublishedResult publish(PublishMessageCommand command);

    /**
     * 非同步發布訊息並回傳確認結果的 {@link CompletableFuture}，適用於高吞吐或批次發布場景。
     *
     * @param command 發布訊息命令
     * @return 非同步發布結果；若 Broker 拒收或逾時將以 {@link MessagePublishException} 失敗完成
     * @throws InvalidMessageCommandException 當命令或必填欄位無效時立即拋出
     */
    CompletableFuture<MessagePublishedResult> publishAsync(PublishMessageCommand command);
}

