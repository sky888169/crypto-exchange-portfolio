# Module 11 — Collateral Lending

## Business Overview

Crypto-backed loans: users pledge crypto as collateral to borrow stablecoins. Real-time LTV monitoring triggers warnings and forced liquidation when collateral value drops.

## Key Data Models

```go
// model/debit.go

type LoanOrder struct {
    OrderID           int64           `gorm:"primaryKey"`
    UserID            int64           `gorm:"column:user_id;index"`
    SymbolID          int64           `gorm:"column:symbol_id"`
    CollateralItemID  int64           `gorm:"column:collateral_item_id"`
    CollateralAmount  decimal.Decimal `gorm:"column:collateral_amount;type:decimal(30,8)"`
    BorrowItemID      int64           `gorm:"column:borrow_item_id"`
    BorrowAmount      decimal.Decimal `gorm:"column:borrow_amount;type:decimal(30,8)"`
    AccruedInterest   decimal.Decimal `gorm:"column:accrued_interest;type:decimal(30,8)"`
    HourlyRate        decimal.Decimal `gorm:"column:hourly_rate;type:decimal(16,8)"`
    LastAccrual       int64           `gorm:"column:last_accrual"`
    Status            string          `gorm:"column:status"` // active/repaid/liquidated
}
```

## Core Code

### `service/debit/loan_service.go`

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

type LoanService struct {
    db         *gorm.DB
    coinRepo   *repository.UserCoinRepo
    loanRepo   *repository.LoanOrderRepo
    symRepo    *repository.DebitSymbolRepo
    tickRepo   *repository.TickRepo
    locker     *lock.RedisLock
}

// ApplyLoan: validates LTV, locks collateral, issues loan.
func (s *LoanService) ApplyLoan(ctx context.Context,
    userID, symbolID int64, collateralAmtStr, borrowAmtStr string) error {

    collateral, _ := decimal.NewFromString(collateralAmtStr)
    borrow, _     := decimal.NewFromString(borrowAmtStr)

    sym, err := s.symRepo.GetByID(ctx, symbolID)
    if err != nil {
        return err
    }

    // Validate LTV = borrow / (collateral × current_price) ≤ max_ltv
    price        := s.tickRepo.GetLastPrice(ctx, sym.CollateralItemID)
    collateralVal := collateral.Mul(price)
    ltv           := borrow.Div(collateralVal).Truncate(4)

    if ltv.GreaterThan(sym.MaxLTV) {
        return fmt.Errorf("LTV %.4f exceeds maximum %.4f", ltv, sym.MaxLTV)
    }

    // Liquidation price preview for user
    liqPrice := s.calcLiqPrice(price, sym.MaxLTV, borrow, collateral)

    lockKey := fmt.Sprintf("debit_apply:%d", userID)
    return s.locker.TryLock(ctx, lockKey, 15*time.Second, func() error {
        escrowID := getDebitEscrowID()
        return s.db.Transaction(func(tx *gorm.DB) error {
            // Lock collateral: user → escrow
            if err := s.coinRepo.DecreaseUsable(tx, userID,   sym.CollateralItemID, collateral); err != nil {
                return err
            }
            if err := s.coinRepo.IncreaseUsable(tx, escrowID, sym.CollateralItemID, collateral); err != nil {
                return err
            }
            // Issue loan: escrow → user
            if err := s.coinRepo.DecreaseUsable(tx, escrowID, sym.BorrowItemID, borrow); err != nil {
                return err
            }
            if err := s.coinRepo.IncreaseUsable(tx, userID,   sym.BorrowItemID, borrow); err != nil {
                return err
            }
            return s.loanRepo.Create(tx, &model.LoanOrder{
                UserID:           userID,
                SymbolID:         symbolID,
                CollateralItemID: sym.CollateralItemID,
                CollateralAmount: collateral,
                BorrowItemID:     sym.BorrowItemID,
                BorrowAmount:     borrow,
                HourlyRate:       sym.HourlyRate,
                LastAccrual:      time.Now().Unix(),
                Status:           "active",
            })
        })
    })
}

// calcLiqPrice: price at which LTV hits liquidation threshold.
// liq_price = total_owed / (collateral × liq_ltv)
func (s *LoanService) calcLiqPrice(
    currentPrice, liqLTV, totalOwed, collateral decimal.Decimal) decimal.Decimal {
    return totalOwed.Div(collateral.Mul(liqLTV)).Truncate(8)
}
```

### `service/debit/ltv_monitor.go` — Background LTV Monitor

```go
// LTVMonitor runs as a background goroutine, checking all active loans periodically.
type LTVMonitor struct {
    loanRepo   *repository.LoanOrderRepo
    tickRepo   *repository.TickRepo
    symRepo    *repository.DebitSymbolRepo
    loanSvc    *LoanService
    noticeSvc  *NoticeService
    logger     *zap.Logger
    interval   time.Duration
}

func (m *LTVMonitor) Run(ctx context.Context) {
    ticker := time.NewTicker(m.interval)
    defer ticker.Stop()

    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            m.checkAll(ctx)
        }
    }
}

func (m *LTVMonitor) checkAll(ctx context.Context) {
    loans, err := m.loanRepo.GetAllActive(ctx)
    if err != nil {
        m.logger.Error("LTV monitor: failed to load loans", zap.Error(err))
        return
    }

    for _, loan := range loans {
        sym, _   := m.symRepo.GetByID(ctx, loan.SymbolID)
        price    := m.tickRepo.GetLastPrice(ctx, loan.CollateralItemID)

        collateralVal := loan.CollateralAmount.Mul(price)
        totalOwed     := loan.BorrowAmount.Add(loan.AccruedInterest)
        ltv           := totalOwed.Div(collateralVal).Truncate(4)

        switch {
        case ltv.GreaterThanOrEqual(sym.LiqLTV):
            // Forced liquidation
            go m.loanSvc.Liquidate(ctx, loan.OrderID, "full")

        case ltv.GreaterThanOrEqual(sym.WarnLTV):
            // Warning notification
            go m.noticeSvc.SendLTVWarning(ctx, loan.UserID, ltv)
        }
    }
}
```

## Interview Talking Points

**Q: How is LTV monitored in real-time?**  
A: `LTVMonitor` runs as a persistent goroutine with a configurable `interval` (e.g., 30s). It reads fresh prices from Redis tick cache, computes `LTV = total_owed / collateral_value` using `shopspring/decimal`, and triggers liquidation or warning accordingly.

**Q: What happens during forced liquidation?**  
A: `Liquidate()` places a market sell order for the collateral. Proceeds repay `borrow + interest` first; any surplus returns to the user. If proceeds are insufficient (price gap), the platform absorbs the shortfall as bad debt.

**Q: How is interest accrued without running every second?**  
A: A cron goroutine runs hourly. For each loan, `interest = principal × hourly_rate × elapsed_hours` is computed since `last_accrual` and appended atomically. Frequency-agnostic — works correctly even if a run is delayed.
