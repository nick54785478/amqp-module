# 轉帳 SAGA 流程與 RabbitMQ 拓撲對應總覽

> **核心觀念**：`2 個 Topic Exchanges` 與 `2 個 SAGA Quorum Queues` 並不是「一條流程一組 Exchange/Queue」，而是**所有轉帳 SAGA 流程共用的傳輸骨幹**，透過 **8 條 Routing Key Bindings** 將正向、補償、快速失敗三條路徑精準分派到對應的監聽器；至於第 3 個佇列 `demo.message.queue` 則屬於非 SAGA 的 `BaseEvent` 預設直發通道。

---

## 1. 獨立流程文件導覽

| 編號 | 流程名稱 | 觸發條件 | 終態 | 涵蓋 `event_logs` 筆數 | 詳細文件 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **01** | **正向轉帳成功流程（Happy Path）** | 轉出餘額充足且轉入帳戶 `ACTIVE` | `COMPLETED` | 5 筆（皆 Priority `4`） | [01-transfer-happy-path.md](./01-transfer-happy-path.md) |
| **02** | **轉入凍結補償退款流程（Compensation）** | 轉出扣款成功後，轉入帳戶為 `FROZEN` | `FAILED`（已退款） | 7 筆（異常與補償為 Priority `9`） | [02-transfer-compensation-refund.md](./02-transfer-compensation-refund.md) |
| **03** | **餘額不足快速失敗流程（Fast-Fail）** | 轉出帳戶餘額不足或為 `FROZEN` | `FAILED`（無須退款） | 3 筆（失敗事件為 Priority `9`） | [03-transfer-insufficient-balance.md](./03-transfer-insufficient-balance.md) |

---

## 2. 2 Exchanges / 3 Queues / 8 Bindings 完整對照矩陣

### Exchanges（2 個）
| Exchange 名稱 | 類型 | 發布來源 | 職責 |
| :--- | :--- | :--- | :--- |
| `transfer.topic` | `topic` | `TransferRepositoryAdapter` | 發布轉帳協調指令事件（啟動扣款、推進入帳、啟動補償、宣告終態） |
| `account.topic` | `topic` | `AccountRepositoryAdapter` | 發布帳戶異動事實事件（開戶、扣款成敗、入帳成敗、補償退款完成） |

### Queues（3 個）
| Queue 名稱 | 類型 | 消費者（Listener） | 歸屬路徑 |
| :--- | :--- | :--- | :--- |
| `account.saga.queue` | `quorum` | [AccountSagaAmqpListener](../../../src/main/java/com/example/amqp/presentation/listener/account/AccountSagaAmqpListener.java) | SAGA 帳務執行入口（扣款／入帳／補償退款） |
| `transfer.saga.reply.queue` | `quorum` | [TransferSagaReplyAmqpListener](../../../src/main/java/com/example/amqp/presentation/listener/transfer/TransferSagaReplyAmqpListener.java) | SAGA 狀態回覆入口（推進 `Transfer` 狀態機） |
| `demo.message.queue` | `quorum` | 無預綁 SAGA 監聽器 | **非 SAGA**：`MessagePublisherPort`（`BaseEvent` 路徑）之預設目標佇列（`app.amqp.destination`） |

### 8 條 Bindings 與三條 SAGA 流程對應表

| # | Source Exchange | Destination Queue | Routing Key | 對應事件類別 | 優先級 | 01 正向 | 02 凍結補償 | 03 餘額不足 |
| :-: | :--- | :--- | :--- | :--- | :-: | :-: | :-: | :-: |
| 1 | `transfer.topic` | `account.saga.queue` | `transfer.requested` | `TransferRequestedEvent` | 4 | ✅ | ✅ | ✅ |
| 2 | `account.topic` | `transfer.saga.reply.queue` | `account.debited` | `AccountDebitedEvent` | 4 | ✅ | ✅ | — |
| 3 | `transfer.topic` | `account.saga.queue` | `transfer.debited` | `TransferDebitedEvent` | 4 | ✅ | ✅ | — |
| 4 | `account.topic` | `transfer.saga.reply.queue` | `account.credited` | `AccountCreditedEvent` | 4 | ✅ | — | — |
| 5 | `account.topic` | `transfer.saga.reply.queue` | `account.credit.failed` | `AccountCreditFailedEvent` | **9** | — | ✅ | — |
| 6 | `transfer.topic` | `account.saga.queue` | `transfer.compensation.started` | `TransferCompensationStartedEvent` | **9** | — | ✅ | — |
| 7 | `account.topic` | `transfer.saga.reply.queue` | `account.refunded` | `AccountRefundedEvent` | **9** | — | ✅ | — |
| 8 | `account.topic` | `transfer.saga.reply.queue` | `account.debit.failed` | `AccountDebitFailedEvent` | **9** | — | — | ✅ |

> [!NOTE]
> **為什麼只有 8 條 Binding，但 `application.yml` 有 11 條路由？**  
> 剩下 3 條為「終態或非 SAGA 廣播事件」，預設不會回流進任何 SAGA 監聽佇列（但全部都會自動寫入 H2 `event_logs` 歷程表）：
> 1. `account.created`（`AccountCreatedEvent`）：開戶事件，非轉帳 SAGA 回覆，刻意不綁入 `transfer.saga.reply.queue`。
> 2. `transfer.completed`（`TransferCompletedEvent`）：轉帳完成終態通知，供未來外部微服務（如通知服務、對帳服務）自由訂閱。
> 3. `transfer.failed`（`TransferFailedEvent`）：轉帳失敗終態通知，供未來外部微服務訂閱。
