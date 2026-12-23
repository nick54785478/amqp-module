# RabbitMQ 4.x（原生 AMQP 1.0）本機建置指南

本目錄提供 `amqp-module` 預設使用的 **RabbitMQ 4.x（`rabbitmq:4-management`）** Docker Compose 建置環境，核心原生支援 AMQP 1.0，並提供「一鍵自動載入」與「純淨空白手動建置」兩種啟動模式。

---

## 1. 目錄檔案說明

| 檔案 | 用途說明 |
| :--- | :--- |
| [docker-compose.yml](./docker-compose.yml) | **純淨空白 RabbitMQ 4.x 服務定義**（Container 名稱 `amqp-rabbitmq4.x`），僅啟用 `loopback_users.guest = false`，不預建任何業務 Exchange / Queue |
| [docker-compose.saga.yml](./docker-compose.saga.yml) | **SAGA 拓撲覆寫檔**：搭配 `docker-compose.yml` 使用，啟動時自動載入 `definitions.json` |
| [definitions.json](./definitions.json) | **完整 SAGA 拓撲定義**：含 `guest`/`guest` 帳號、4 個 Exchanges（2 Topic + 2 Direct DLX）、6 個 Quorum Queues（3 主佇列 + 3 DLQ，含 `x-delivery-limit: 5`）與 11 條 Bindings |

---

## 2. 預設連線資訊與環境變數

| 項目 | 預設值 | 環境變數 | 說明 |
| :--- | :--- | :--- | :--- |
| **AMQP 1.0 埠** | `5672` | `RABBITMQ_AMQP_PORT` | 應用程式 AMQP 1.0 連線埠 |
| **Management UI** | `15672` | `RABBITMQ_MGMT_PORT` | 瀏覽器管理介面：`http://localhost:15672` |
| **管理員帳密** | `guest` / `guest` | — | 已於 `rabbitmq.conf` 設定 `loopback_users.guest = false` 允許本機登入 |

---

## 3. 啟動建置方式（二選一）

> **注意**：RabbitMQ 不允許直接修改已存在佇列的 DLX 或 `x-delivery-limit` 參數。若需切換定義檔或重新套用最新拓撲，請先執行 `down -v` 清除舊狀態。

### 方式 1：純淨空白啟動，再透過手動指令新增拓撲

直接執行 [docker-compose.yml](./docker-compose.yml) 即可啟動完全空白的 RabbitMQ 4.x（**不載入 `definitions.json`，無環境變數殘留風險**，僅保留預設 `guest`/`guest` 帳號與 `/` vhost），再自行透過 `rabbitmqadmin` v2 手動建立拓撲：

```powershell
# 1. 啟動純淨空白容器（PowerShell / CMD / bash 通用）
docker compose -f docker-compose/rabbitmq/docker-compose.yml down -v
docker compose -f docker-compose/rabbitmq/docker-compose.yml up -d

# 2. 建立 4 個 Exchanges（2 Topic + 2 Direct DLX）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" exchanges declare --name "transfer.topic" --type "topic" --durable true
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" exchanges declare --name "account.topic" --type "topic" --durable true
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" exchanges declare --name "saga.dlx" --type "direct" --durable true
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" exchanges declare --name "demo.dlx" --type "direct" --durable true

# 3. 建立 3 個死信佇列（DLQ）與 3 個主佇列（Quorum Queue + 原生 DLX + x-delivery-limit=5）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "demo.message.dlq" --type "quorum" --durable true --auto-delete false
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "account.saga.dlq" --type "quorum" --durable true --auto-delete false
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "transfer.saga.reply.dlq" --type "quorum" --durable true --auto-delete false

docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "demo.message.queue" --type "quorum" --durable true --auto-delete false --arguments '{\"x-dead-letter-exchange\":\"demo.dlx\",\"x-dead-letter-routing-key\":\"demo.message.dlq\",\"x-delivery-limit\":5}'
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "account.saga.queue" --type "quorum" --durable true --auto-delete false --arguments '{\"x-dead-letter-exchange\":\"saga.dlx\",\"x-dead-letter-routing-key\":\"account.saga.dlq\",\"x-delivery-limit\":5}'
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues declare --name "transfer.saga.reply.queue" --type "quorum" --durable true --auto-delete false --arguments '{\"x-dead-letter-exchange\":\"saga.dlx\",\"x-dead-letter-routing-key\":\"transfer.saga.reply.dlq\",\"x-delivery-limit\":5}'

# 4. 建立 11 條 Bindings（8 條 SAGA + 3 條 DLQ；注意勿對 account.topic 誤綁 account.#）
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "transfer.topic" --destination-type "queue" --destination "account.saga.queue" --routing-key "transfer.requested"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "transfer.topic" --destination-type "queue" --destination "account.saga.queue" --routing-key "transfer.debited"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "transfer.topic" --destination-type "queue" --destination "account.saga.queue" --routing-key "transfer.compensation.started"

docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "account.topic" --destination-type "queue" --destination "transfer.saga.reply.queue" --routing-key "account.debited"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "account.topic" --destination-type "queue" --destination "transfer.saga.reply.queue" --routing-key "account.debit.failed"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "account.topic" --destination-type "queue" --destination "transfer.saga.reply.queue" --routing-key "account.credited"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "account.topic" --destination-type "queue" --destination "transfer.saga.reply.queue" --routing-key "account.credit.failed"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "account.topic" --destination-type "queue" --destination "transfer.saga.reply.queue" --routing-key "account.refunded"

docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "demo.dlx" --destination-type "queue" --destination "demo.message.dlq" --routing-key "demo.message.dlq"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "saga.dlx" --destination-type "queue" --destination "account.saga.dlq" --routing-key "account.saga.dlq"
docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" bindings declare --source "saga.dlx" --destination-type "queue" --destination "transfer.saga.reply.dlq" --routing-key "transfer.saga.reply.dlq"
```

### 方式 2：執行 `docker compose up -d` 時自動帶入完整拓撲配置

加上覆寫檔 [docker-compose.saga.yml](./docker-compose.saga.yml)，啟動時會自動匯入 [definitions.json](./definitions.json) 並一次建好全部 4 Exchanges / 6 Quorum Queues / 11 Bindings 與 DLX/DLQ（PowerShell / CMD / bash 通用）：

```powershell
docker compose -f docker-compose/rabbitmq/docker-compose.yml -f docker-compose/rabbitmq/docker-compose.saga.yml down -v
docker compose -f docker-compose/rabbitmq/docker-compose.yml -f docker-compose/rabbitmq/docker-compose.saga.yml up -d
```

---

## 4. 驗證建置與啟動應用程式

```powershell
# 確認容器健康與拓撲建立完成
docker ps --filter "name=amqp-rabbitmq4.x"
docker exec amqp-rabbitmq4.x rabbitmqctl list_exchanges name type durable
docker exec amqp-rabbitmq4.x rabbitmqctl list_queues name type messages consumers arguments
docker exec amqp-rabbitmq4.x rabbitmqctl list_bindings source_name destination_name routing_key

# 啟動 Spring Boot（預設 Profile 即為 rabbitmq，對應 application-rabbitmq.yml）
.\mvnw.cmd spring-boot:run
```

啟動後可開啟 RabbitMQ Management UI（`http://localhost:15672`，`guest` / `guest`）：
- **Connections** 分頁可確認協定為 **`AMQP 1.0`**。
- **Queues** 分頁確認 `account.saga.queue` 與 `transfer.saga.reply.queue` 各有 `1` 個活躍 Consumer。

---

## 5. 常用維運與停止指令

```powershell
# 清空所有業務與 DLQ 佇列殘留訊息
foreach ($q in @("demo.message.queue", "demo.message.dlq", "account.saga.queue", "account.saga.dlq", "transfer.saga.reply.queue", "transfer.saga.reply.dlq")) {
    docker exec amqp-rabbitmq4.x rabbitmqadmin --username "guest" --password "guest" --vhost "/" queues purge --name $q
}

# 停止容器（保留狀態）
docker compose -f docker-compose/rabbitmq/docker-compose.yml down

# 停止並徹底清除資料卷（重建乾淨環境）
docker compose -f docker-compose/rabbitmq/docker-compose.yml down -v
```

> **延伸閱讀**：詳細測試前核對與 4 份 API 端到端測試劇本請見 [rabbitmq-saga-topology-setup.md](../../doc/testing/rabbitmq-saga-topology-setup.md) 與 [doc/testing/](../../doc/testing/)。
