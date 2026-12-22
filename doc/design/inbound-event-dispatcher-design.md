# 入站事件策略工廠設計文件（Scoped `InboundEventDispatcher`）

> **適用範圍**：`amqp-module` 通用 AMQP 1.0 多事件佇列（特別是 SAGA 邊界）入站分派機制  
> **架構依據**：[AGENTS.md](../../.agents/AGENTS.md)｜[inbound-event-dispatching-architecture.md](../architecture/inbound-event-dispatching-architecture.md)

---

## 1. 設計核心：Scoped 分派器（避免全域單例大雜燴）

`InboundEventDispatcher` 定位為 `amqp-module` 提供的**通用策略分派元件，但刻意不註冊為全系統單一全域 Bean**：
- **適用對象**：單一佇列需承接多種異質事件的 **SAGA 參與／回覆監聽器**（如 `TransferSagaReplyAmqpListener` 承接 5 種回覆事件、`AccountSagaAmqpListener` 承接 3 種事件）。
- **不強迫單一事件消費者使用**：若一般 EDA 消費者只訂閱單一事件（如通知服務只收 `InvoiceIssuedEvent`），直接於 Listener 呼叫 Assembler + UseCase 即可，無須套用 Dispatcher。
- **編譯期邊界隔離**：每個 SAGA 邊界各自宣告專屬標記子介面（`AccountSagaEventHandler`、`TransferSagaReplyEventHandler`），Spring 自動依型別只將屬於該 SAGA 的策略注入對應 Listener 的獨立 `InboundEventDispatcher`，徹底杜絕跨 SAGA 汙染。

---

## 2. 元件結構

```text
src/main/java/com/example/amqp/
├── config/
│   └── SagaConfiguration.java                         # 各自組裝 Account 與 Transfer 的 Scoped Dispatcher
└── presentation/
    ├── resource/in/
    │   └── ReceiveInboundEventResource.java           # 通用入站載體（V + N + Resource）
    └── listener/
        ├── shared/                                    # 【amqp-module 共用元件，無全域 Bean】
        │   ├── InboundEventHandler.java               # 通用策略介面（eventName + handle）
        │   └── InboundEventDispatcher.java            # Scoped 策略分派器（綁定單一 queue）
        ├── account/                                   # 【Account 切片內聚】
        │   ├── AccountSagaAmqpListener.java           # 持有 account 專屬 Scoped Dispatcher（3 策略）
        │   └── AccountSagaEventHandler.java
        └── transfer/                                  # 【Transfer 切片內聚】
            ├── TransferSagaReplyAmqpListener.java     # 持有 transfer 專屬 Scoped Dispatcher（5 策略）
            └── TransferSagaReplyEventHandler.java
```

---

## 3. 類別圖

```mermaid
classDiagram
    class InboundEventHandler {
        <<interface>>
        +String eventName()
        +void handle(ReceiveInboundEventResource resource)
        +static InboundEventHandler of(eventName, consumer)
    }

    class AccountSagaEventHandler {
        <<interface>>
        +static AccountSagaEventHandler of(eventName, consumer)
    }

    class TransferSagaReplyEventHandler {
        <<interface>>
        +static TransferSagaReplyEventHandler of(eventName, consumer)
    }

    class InboundEventDispatcher {
        -String queue
        -Map~String, InboundEventHandler~ registry
        +InboundEventDispatcher(String queue, List~? extends InboundEventHandler~ handlers)
        +void dispatch(String eventName, ReceiveInboundEventResource resource)
    }

    class AccountSagaAmqpListener {
        -InboundEventDispatcher dispatcher
        +void onMessage(ReceiveInboundEventResource resource, String eventName)
    }

    class TransferSagaReplyAmqpListener {
        -InboundEventDispatcher dispatcher
        +void onMessage(ReceiveInboundEventResource resource, String eventName)
    }

    InboundEventHandler <|-- AccountSagaEventHandler
    InboundEventHandler <|-- TransferSagaReplyEventHandler
    AccountSagaAmqpListener --> InboundEventDispatcher : scoped to account.saga.queue
    TransferSagaReplyAmqpListener --> InboundEventDispatcher : scoped to transfer.saga.reply.queue
    InboundEventDispatcher o-- InboundEventHandler : only handlers in its own scope
```

---

## 4. 組裝與擴充方式

```java
// SagaConfiguration.java — 依 SAGA 邊界各自組裝獨立的 InboundEventDispatcher
@Bean
public AccountSagaAmqpListener accountSagaAmqpListener(List<AccountSagaEventHandler> handlers) {
    return new AccountSagaAmqpListener(
            new InboundEventDispatcher(AccountSagaAmqpListener.QUEUE_ADDRESS, handlers));
}

@Bean
public TransferSagaReplyAmqpListener transferSagaReplyAmqpListener(
        List<TransferSagaReplyEventHandler> handlers) {
    return new TransferSagaReplyAmqpListener(
            new InboundEventDispatcher(TransferSagaReplyAmqpListener.QUEUE_ADDRESS, handlers));
}
```

- **新增該 SAGA 內的事件**：只要新增一個實作 `TransferSagaReplyEventHandler` 的 Bean（宣告式 `of(...)` 或獨立類別皆可），自動加入 `TransferSagaReplyAmqpListener` 的專屬分派器，完全不改 Listener 也不影響其他 SAGA。
- **建立另一條新 SAGA**：新建專屬標記介面（例如 `RefundSagaReplyEventHandler extends InboundEventHandler`）與專屬 `InboundEventDispatcher` 實例即可完全隔離。

---

## 5. 防呆與測試規格

1. **邊界隔離**：兩個 Scoped 分派器各自維護獨立事件表，可同時處理同名事件且跨邊界誤投遞時一律拒收。
2. **啟動期 Fail-Fast**：同一邊界內重複註冊相同 `eventName` 立即拋出 `IllegalStateException`。
3. **毒藥訊息拒收**：缺少或未註冊 `x-event-name` 一律拋出 `AmqpRejectAndDontRequeueException`。
4. **單元測試**：[InboundEventDispatcherTest.java](../../src/test/java/com/example/amqp/presentation/listener/shared/InboundEventDispatcherTest.java)；**整合測試**：[TransferSagaIntegrationTest.java](../../src/test/java/com/example/amqp/infrastructure/adapter/TransferSagaIntegrationTest.java)。
