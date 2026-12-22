package com.example.amqp.presentation.controller;

import com.example.amqp.application.contract.dto.AccountGottenResult;
import com.example.amqp.application.port.in.GetAccountUseCase;
import com.example.amqp.application.port.in.ManageAccountUseCase;
import com.example.amqp.presentation.assembler.AccountResourceAssembler;
import com.example.amqp.presentation.resource.in.CreateAccountResource;
import com.example.amqp.presentation.resource.in.DepositAccountResource;
import com.example.amqp.presentation.resource.out.AccountRetrievedResource;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 使用者帳戶 REST 控制器（Presentation Layer）。
 */
@RestController
@RequestMapping("/api/accounts")
@Tag(name = "Account", description = "使用者帳戶開戶、儲值與餘額查詢端點（參與訂單 SAGA 扣款與補償退款）")
public class AccountController {

    private final ManageAccountUseCase manageAccountUseCase;
    private final GetAccountUseCase getAccountUseCase;
    private final AccountResourceAssembler assembler;

    public AccountController(
            ManageAccountUseCase manageAccountUseCase,
            GetAccountUseCase getAccountUseCase,
            AccountResourceAssembler assembler) {
        this.manageAccountUseCase = manageAccountUseCase;
        this.getAccountUseCase = getAccountUseCase;
        this.assembler = assembler;
    }

    @PostMapping
    @Operation(summary = "建立使用者帳戶", description = "落地至 H2 accounts 資料表，並於交易提交後發布 AccountCreatedEvent")
    public ResponseEntity<AccountRetrievedResource> create(@RequestBody CreateAccountResource resource) {
        AccountGottenResult result = manageAccountUseCase.create(assembler.toCreateCommand(resource));
        return ResponseEntity.status(HttpStatus.CREATED).body(assembler.toRetrievedResource(result));
    }

    @PostMapping("/customer/{customerId}/deposit")
    @Operation(summary = "使用者帳戶儲值", description = "為啟用中的使用者帳戶增加可用餘額")
    public ResponseEntity<AccountRetrievedResource> deposit(
            @PathVariable String customerId,
            @RequestBody DepositAccountResource resource) {
        AccountGottenResult result = manageAccountUseCase.deposit(assembler.toDepositCommand(customerId, resource));
        return ResponseEntity.ok(assembler.toRetrievedResource(result));
    }

    @PostMapping("/customer/{customerId}/freeze")
    @Operation(summary = "凍結使用者帳戶", description = "將帳戶設為 FROZEN（可用於實測轉入失敗觸發 SAGA 高優先級補償退款）")
    public ResponseEntity<AccountRetrievedResource> freeze(@PathVariable String customerId) {
        AccountGottenResult result = manageAccountUseCase.freeze(assembler.toFreezeCommand(customerId));
        return ResponseEntity.ok(assembler.toRetrievedResource(result));
    }

    @GetMapping("/customer/{customerId}")
    @Operation(summary = "依客戶編號查詢帳戶餘額", description = "檢視 SAGA 扣款或失敗補償退款後的即時餘額")
    public ResponseEntity<AccountRetrievedResource> getByCustomerId(@PathVariable String customerId) {
        AccountGottenResult result = getAccountUseCase.get(assembler.toGetQuery(customerId));
        return ResponseEntity.ok(assembler.toRetrievedResource(result));
    }
}
