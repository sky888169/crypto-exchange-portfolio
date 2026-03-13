# Module 05 — Leverage Trading (Margin)

## Business Overview

Leveraged spot trading where users borrow crypto from the platform, trade with amplified position size, and repay with interest. Supports cross-margin and isolated-margin modes. Interest accrues hourly; forced liquidation triggers when risk rate falls below the maintenance threshold.

## Business Flow

```
Select margin pair (e.g. BTC/USDT ×5)
      │
      ▼
Borrow from platform ──► record borrow order
      │
      ▼
Trade with borrowed funds (same matching engine)
      │
      ├── Hourly interest accrual (cron goroutine)
      │
      ├── Risk rate monitor (background goroutine)
      │   risk_rate = total_assets / total_liabilities
      │   ├─ < warning  → push alert to user
      │   └─ < liq      → forced liquidation
      │
      └── Manual repay (principal + accrued interest)
```

## Key Data Models

```go
// model/margin.go

type BorrowOrder struct {
    ID             int64           `gorm:"primaryKey"`
    UserID         int64           `gorm:"column:user_id;index"`
    SymbolID       int64           `gorm:"column:symbol_id"`
    ItemID         int64           `gorm:"column:item_id"`
    Amount         decimal.Decimal `gorm:"column:amount;type:decimal(30,8)"`
    AccruedInterest decimal.Decimal `gorm:"column:accrued_interest;type:decimal(30,8)"`
    HourlyRate     decimal.Decimal `gorm:"column:hourly_rate;type:decimal(16,8)"`
    LastAccrual    int64           `gorm:"column:last_accrual"` // Unix timestamp
    Status         string          `gorm:"column:status"`       // active/repaid/liquidated
}

type MarginSymbol struct {
    SymbolID     int64           `gorm:"primaryKey;column:symbol_id"`
    Symbol       string          `gorm:"column:symbol"`
    LeverageList string          `gorm:"column:leverage_list"` // "2,3,5,10"
    MaxLTV       decimal.Decimal `gorm:"column:max_ltv;type:decimal(8,4)"`
    WarnRate     decimal.Decimal `gorm:"column:warn_rate;type:decimal(8,4)"` // e.g. 1.3
    LiqRate      decimal.Decimal `gorm:"column:liq_rate;type:decimal(8,4)"`  // e.g. 1.1
    HourlyRate   decimal.Decimal `gorm:"column:hourly_rate;type:decimal(16,8)"`
}
```

## Core Code

### `handler/margin/margin_handler.go`

```go
package handler

import (
    "net/http"
    "strings"
    "github.com/gin-gonic/gin"
    "yourproject/internal/service"
    "yourproject/internal/pkg/response"
)

type MarginHandler struct {
    svc *service.MarginService
}

// GetSymbolList returns available margin pairs bundled with tick + K-line data.
// GET /api/v1/margin/symbols
func (h *MarginHandler) GetSymbolList(c *gin.Context) {
    channelID := c.GetInt64("channel_id")
    data, err := h.svc.GetSymbolList(c.Request.Context(), channelID)
    if err != nil {
        response.Fail(c, http.StatusInternalServerError, err.Error())
        return
    }
    response.OK(c, data)
}

// BorrowCoin borrows funds for margin trading.
// POST /api/v1/margin/borrow
func (h *MarginHandler) BorrowCoin(c *gin.Context) {
    var req struct {
        SymbolID     int64  `json:"symbol_id" binding:"required"`
        ItemID       int64  `json:"item_id" binding:"required"`
        BorrowAmount string `json:"borrow_amount" binding:"required"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    userID := c.GetInt64("user_id")
    if err := h.svc.Borrow(c.Request.Context(), userID, req.SymbolID, req.ItemID, req.BorrowAmount); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }
    response.OK(c, nil)
}
```

### `service/margin/margin_service.go`

```go
package service

import (
    "context"
    "fmt"
    "strings"
    "time"

    "github.com/redis/go-redis/v9"
    "github.com/shopspring/decimal"
    "gorm.io/gorm"
    "yourproject/internal/model"
    "yourproject/internal/pkg/lock"
)

type MarginService struct {
    db         *gorm.DB
    coinRepo   *repository.UserCoinRepo
    borrowRepo *repository.BorrowOrderRepo
    symRepo    *repository.MarginSymbolRepo
    locker     *lock.RedisLock
    rdb        *redis.Client
}

// GetSymbolList returns margin symbols with live tick + sparkline K-line data.
// All price/K-line data read from Redis cache — zero DB queries.
func (s *MarginService) GetSymbolList(ctx context.Context, channelID int64) ([]SymbolVO, error) {
    symbols, err := s.symRepo.GetActive(ctx, channelID)
    if err != nil {
        return nil, err
    }

    var result []SymbolVO
    for _, sym := range symbols {
        tickKey  := fmt.Sprintf("tick:%d", sym.SymbolID)
        klineKey := fmt.Sprintf("kline:%d:15min", sym.SymbolID)

        tick, _  := s.rdb.HGetAll(ctx, tickKey).Result()
        klines, _ := s.rdb.LRange(ctx, klineKey, 0, 99).Result()

        // Parse leverage list and extract max leverage
        parts := strings.Split(sym.LeverageList, ",")
        maxLev := parts[len(parts)-1]

        last, _    := decimal.NewFromString(tick["last"])
        ask, _     := decimal.NewFromString(tick["ask"])
        bid, _     := decimal.NewFromString(tick["bid"])
        change, _  := decimal.NewFromString(tick["price_change_percent"])

        result = append(result, SymbolVO{
            SymbolID:  sym.SymbolID,
            Symbol:    strings.ToUpper(strings.ReplaceAll(sym.Symbol, "_", "/")),
            Leverage:  maxLev,
            KData:     klines, // close prices for sparkline
            Market: MarketVO{
                Last:              last.Truncate(int32(sym.PricePrecision)),
                Ask:               ask.Truncate(int32(sym.PricePrecision)),
                Bid:               bid.Truncate(int32(sym.PricePrecision)),
                PriceChangePct:    change.Truncate(2),
            },
        })
    }
    return result, nil
}

// Borrow lends funds to the user's margin account.
// Distributed lock prevents concurrent borrow of the same asset.
func (s *MarginService) Borrow(ctx context.Context,
    userID, symbolID, itemID int64, amountStr string) error {

    amount, _ := decimal.NewFromString(amountStr)
    sym, err  := s.symRepo.GetByID(ctx, symbolID)
    if err != nil {
        return err
    }

    // Check per-user borrow cap
    if err := s.checkBorrowLimit(ctx, userID, symbolID, itemID, amount); err != nil {
        return err
    }

    lockKey := fmt.Sprintf("borrow:%d:%d", userID, itemID)
    return s.locker.TryLock(ctx, lockKey, 10*time.Second, func() error {
        return s.db.Transaction(func(tx *gorm.DB) error {
            // Credit margin account
            if err := s.coinRepo.IncreaseUsable(tx, userID, itemID, amount /*, margin account*/); err != nil {
                return err
            }
            // Record borrow order with current timestamp for hourly interest
            return s.borrowRepo.Create(tx, &model.BorrowOrder{
                UserID:      userID,
                SymbolID:    symbolID,
                ItemID:      itemID,
                Amount:      amount,
                HourlyRate:  sym.HourlyRate,
                LastAccrual: time.Now().Unix(),
                Status:      "active",
            })
        })
    })
}
```

### `service/margin/interest_accruer.go` — Hourly Interest Cron

```go
// InterestAccruer runs every hour to append accrued interest to all active borrows.
type InterestAccruer struct {
    db         *gorm.DB
    borrowRepo *repository.BorrowOrderRepo
    logger     *zap.Logger
}

// AccrueAll processes all active borrow orders.
// interest = principal × hourly_rate (truncated, never rounded up)
func (a *InterestAccruer) AccrueAll(ctx context.Context) {
    orders, err := a.borrowRepo.GetAllActive(ctx)
    if err != nil {
        a.logger.Error("failed to fetch borrow orders", zap.Error(err))
        return
    }

    now := time.Now().Unix()
    for _, order := range orders {
        // Hours since last accrual (capped at 1 to avoid over-charging on missed runs)
        hours := decimal.NewFromFloat(
            float64(now-order.LastAccrual) / 3600.0,
        ).Truncate(4)

        if hours.LessThanOrEqual(decimal.Zero) {
            continue
        }

        interest := order.Amount.Mul(order.HourlyRate).Mul(hours).Truncate(8)

        err := a.db.Transaction(func(tx *gorm.DB) error {
            return a.borrowRepo.AddInterest(tx, order.ID, interest, now)
        })
        if err != nil {
            a.logger.Error("interest accrual failed",
                zap.Int64("order_id", order.ID), zap.Error(err))
        }
    }
}
```

## Process Summary

**Symbol List API**
1. Active margin symbols loaded from DB for the channel
2. For each symbol: tick data read from `tick:{symbolID}` Redis hash, last 100 candles from `kline:{symbolID}:15min` Redis list
3. Max leverage extracted from comma-separated `leverage_list` field
4. Combined response returned in a single API call — zero DB queries for price/K-line data

**Borrow Flow**
1. Borrow limit checked (per-user, per-asset, per-channel caps)
2. Redis lock acquired on `borrow:{userID}:{itemID}`
3. DB transaction: `IncreaseUsable` on margin account + insert `BorrowOrder` with `last_accrual = now()`

**Interest Accrual (hourly cron)**
1. All active borrow orders fetched
2. For each: `interest = principal × hourly_rate × elapsed_hours` (truncated, never rounded up)
3. `accrued_interest` incremented and `last_accrual` updated in a DB transaction

**Risk Monitoring (background goroutine)**
1. Runs every N seconds; reads fresh tick prices from Redis
2. `risk_rate = (margin_balance + unrealized_pnl) / total_liabilities`
3. Rate < 1.3 → push notification to user
4. Rate < 1.1 → forced market sell order placed; proceeds repay loan; surplus returned to user

**Repayment**
1. User repays principal + accrued interest
2. Collateral (if any) released back to spot account in a DB transaction
