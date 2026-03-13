# Module 14 — Payroll / Batch Crypto Payout

## Business Overview

Enterprise bulk payout system. Companies create batch tasks specifying recipient addresses and amounts; the platform validates, queues, and broadcasts on-chain — with per-recipient status tracking and CSV export.

## Key Data Models

```go
// model/wage.go

type WageExchange struct {
    ID            int64           `gorm:"primaryKey"`
    UserID        int64           `gorm:"column:user_id;index"`
    ItemID        int64           `gorm:"column:item_id"`
    Amount        decimal.Decimal `gorm:"column:amount;type:decimal(30,8)"`
    ToAddress     string          `gorm:"column:to_address"`
    ChainTag      string          `gorm:"column:chain_tag"`
    CoinOutStatus int8            `gorm:"column:coin_out_status"` // 0=draft,1=pending,2=broadcasting,3=done,4=failed
    TxHash        string          `gorm:"column:tx_hash"`
    CreatedAt     int64           `gorm:"column:created_at;autoCreateTime"`
}

type WageExchangeTemp struct {
    ID        int64           `gorm:"primaryKey"`
    TaskID    string          `gorm:"column:task_id;index"`
    UserID    int64           `gorm:"column:user_id"`
    ItemID    int64           `gorm:"column:item_id"`
    Amount    decimal.Decimal `gorm:"column:amount;type:decimal(30,8)"`
    ToAddress string          `gorm:"column:to_address"`
    ChainTag  string          `gorm:"column:chain_tag"`
}
```

## Core Code

### `handler/wage/wage_handler.go`

```go
package handler

import (
    "encoding/csv"
    "net/http"
    "time"

    "github.com/gin-gonic/gin"
    "yourproject/internal/service"
    "yourproject/internal/pkg/response"
)

type WageHandler struct {
    svc *service.WageService
}

// ListRecords returns payout history for the enterprise account.
// GET /api/v1/wage/list
func (h *WageHandler) ListRecords(c *gin.Context) {
    // Hard gate: only WAGE account type
    if !isWageAccount(c) {
        response.Fail(c, http.StatusForbidden, "not a wage account")
        return
    }

    var filter service.WageFilter
    c.ShouldBindQuery(&filter)
    filter.UserID = c.GetInt64("user_id")

    page, pageSize := getPagination(c)
    records, total, err := h.svc.ListRecords(c.Request.Context(), filter, page, pageSize)
    if err != nil {
        response.Fail(c, http.StatusInternalServerError, err.Error())
        return
    }
    response.OKWithTotal(c, records, total)
}

// SubmitBatch validates and submits a staged batch payout task.
// POST /api/v1/wage/submit
func (h *WageHandler) SubmitBatch(c *gin.Context) {
    if !isWageAccount(c) {
        response.Fail(c, http.StatusForbidden, "not a wage account")
        return
    }

    var req struct {
        TaskID string `json:"task_id" binding:"required"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    userID := c.GetInt64("user_id")
    if err := h.svc.SubmitBatch(c.Request.Context(), userID, req.TaskID); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }
    response.OK(c, nil)
}

// ExportCSV exports payout records as a downloadable CSV.
// GET /api/v1/wage/export
func (h *WageHandler) ExportCSV(c *gin.Context) {
    if !isWageAccount(c) {
        response.Fail(c, http.StatusForbidden, "not a wage account")
        return
    }

    userID  := c.GetInt64("user_id")
    records, _, _ := h.svc.ListRecords(c.Request.Context(), service.WageFilter{UserID: userID}, 1, 10000)

    filename := "payroll_" + time.Now().Format("20060102") + ".csv"
    c.Header("Content-Disposition", "attachment; filename="+filename)
    c.Header("Content-Type", "text/csv")

    w := csv.NewWriter(c.Writer)
    defer w.Flush()

    w.Write([]string{"Address", "Amount", "Asset", "Chain", "Status", "TxHash", "Time"})
    for _, r := range records {
        w.Write([]string{
            r.ToAddress,
            r.Amount.String(),
            r.ItemName,
            r.ChainTag,
            r.StatusLabel,
            r.TxHash,
            time.Unix(r.CreatedAt, 0).Format("2006-01-02 15:04:05"),
        })
    }
}
```

### `service/wage/wage_service.go` — Batch Submission

```go
package service

import (
    "context"
    "errors"
    "fmt"
    "time"

    "github.com/shopspring/decimal"
    "gorm.io/gorm"
    "yourproject/internal/model"
    "yourproject/internal/pkg/lock"
)

type WageService struct {
    db       *gorm.DB
    tempRepo *repository.WageExchangeTempRepo
    exchRepo *repository.WageExchangeRepo
    coinRepo *repository.UserCoinRepo
    locker   *lock.RedisLock
}

// SubmitBatch validates total balance, then creates payout records and triggers processing.
func (s *WageService) SubmitBatch(ctx context.Context, userID int64, taskID string) error {
    // Load staged recipients from temporary table
    recipients, err := s.tempRepo.GetByTask(ctx, taskID, userID)
    if err != nil || len(recipients) == 0 {
        return errors.New("no recipients in task")
    }

    // Aggregate total per asset (item_id + chain_tag)
    totals := make(map[int64]decimal.Decimal)
    for _, r := range recipients {
        totals[r.ItemID] = totals[r.ItemID].Add(r.Amount)
    }

    // Check balance sufficiency for all assets before any deduction
    for itemID, total := range totals {
        coin, err := s.coinRepo.GetByUserItem(ctx, userID, itemID, 1)
        if err != nil || coin.Usable.LessThan(total) {
            return fmt.Errorf("insufficient balance for item %d (need %s)", itemID, total)
        }
    }

    lockKey := fmt.Sprintf("wage_batch:%d:%s", userID, taskID)
    return s.locker.TryLock(ctx, lockKey, 30*time.Second, func() error {
        return s.db.Transaction(func(tx *gorm.DB) error {
            // Deduct total per asset in one shot
            for itemID, total := range totals {
                if err := s.coinRepo.DecreaseUsable(tx, userID, itemID, total); err != nil {
                    return err
                }
            }

            // Create individual payout records (each tracks its own on-chain status)
            for _, r := range recipients {
                if err := s.exchRepo.Create(tx, &model.WageExchange{
                    UserID:        userID,
                    ItemID:        r.ItemID,
                    Amount:        r.Amount,
                    ToAddress:     r.ToAddress,
                    ChainTag:      r.ChainTag,
                    CoinOutStatus: 1, // pending broadcast
                }); err != nil {
                    return err
                }
            }
            return nil
        })
    })
}
```

## Process Summary

**Access Control**
- Every payroll handler checks `account_type == TYPE_WAGE` from JWT claims as the first step
- Regular user accounts are rejected before any business logic executes

**Batch Preparation**
1. Enterprise user uploads recipient list → stored in `WageExchangeTemp` staging table
2. Operator previews and adjusts the list before final submission

**Batch Submission**
1. Staged recipients loaded from temp table
2. Total payout amount aggregated per asset (`itemID`)
3. Balance sufficiency validated for all assets — fail-fast if any asset is short
4. Redis lock acquired on `wage_batch:{userID}:{taskID}`
5. DB transaction: `DecreaseUsable` per asset (total) + insert individual `WageExchange` rows (status: `pending broadcast`)

**On-chain Broadcast**
1. Background worker polls `coin_out_status = 1 (pending)` rows
2. Each row broadcast to chain independently
3. On success: `tx_hash` saved, status → `done`; on failure: status → `failed`

**Partial Failure Handling**
- Each recipient row has its own `coin_out_status`
- Failed rows can be investigated and retried independently without affecting completed payouts

**Audit Export**
- Operator can export all payout records as CSV at any time, including `tx_hash` and timestamps for accounting reconciliation
