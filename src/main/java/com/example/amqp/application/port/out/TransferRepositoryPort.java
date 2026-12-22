package com.example.amqp.application.port.out;

import com.example.amqp.domain.transfer.aggregate.root.Transfer;
import com.example.amqp.domain.transfer.aggregate.vo.TransferId;

import java.util.Optional;

/**
 * 轉帳持久化儲存庫出站埠（Outbound Port：{@code N + Repository + Port}）。
 *
 * <p>位於應用層 {@code port/out/}，定義應用服務對基礎設施層（{@code TransferRepositoryAdapter}）
 * 提出之轉帳狀態落地與領域事件發布合約；傳參與回傳皆限定為純 Java 領域物件，不含任何 JPA 技術細節。</p>
 */
public interface TransferRepositoryPort {

    /**
     * 儲存轉帳聚合根，於當前資料庫交易內寫入 {@code event_logs} 歷程表，
     * 並排程於交易提交（{@code AFTER_COMMIT}）後透過 AMQP 1.0 自動發布聚合根累積之領域事件。
     *
     * @param transfer 待儲存的轉帳聚合根
     * @return 持久化後包含最新樂觀鎖版本號之 {@link Transfer} 聚合根
     */
    Transfer save(Transfer transfer);

    /**
     * 依轉帳識別碼查詢並還原轉帳聚合根。
     *
     * @param transferId 轉帳識別碼值物件
     * @return 對應之 {@link Transfer} 聚合根（若不存在則為 {@link Optional#empty()}）
     */
    Optional<Transfer> findById(TransferId transferId);
}
