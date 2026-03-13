# Module 07 — Wealth Management & Profit Sharing

## Business Overview

Investment product platform: fixed-term, flexible, quantitative, ICO pool, DeFi staking, cloud mining. Revenue is split between the product operator (trader) and holders (users) via a configurable basis-point profit ratio. Daily earnings are distributed by a background cron worker.

## Key Data Models

```go
// model/finances.go

type FinancesProduct struct {
    ProductID     int64           `gorm:"primaryKey;column:product_id"`
    ChannelID     int64           `gorm:"column:channel_id"`
    ProductType   string          `gorm:"column:product_type"` // fixed/demand/quant/ico
    AnnualRate    decimal.Decimal `gorm:"column:annual_rate;type:decimal(10,4)"`
    // Basis points: 10500 = operator gets 5%, user gets 95%
    TraderProfit  int             `gorm:"column:trader_profit"`
    TotalAmount   decimal.Decimal `gorm:"column:total_amount;type:decimal(30,8)"`
    AlreadyBought decimal.Decimal `gorm:"column:already_buy_amount;type:decimal(30,8)"`
    MinBuy        decimal.Decimal `gorm:"column:min_buy;type:decimal(30,8)"`
    MaxBuy        decimal.Decimal `gorm:"column:max_buy;type:decimal(30,8)"`
    TermDays      int             `gorm:"column:term_days"` // 0 = flexible
    Status        int8            `gorm:"column:status"`
}

type UserFinancesPosition struct {
    PosID       int64           `gorm:"primaryKey;column:ufp_id"`
    UserID      int64           `gorm:"column:user_id;index"`
    ProductID   int64           `gorm:"column:product_id"`
    ItemID      int64           `gorm:"column:item_id"`
    Amount      decimal.Decimal `gorm:"column:amount;type:decimal(30,8)"`
    // Snapshot at purchase time — immune to future rate changes
    AnnualRate  decimal.Decimal `gorm:"column:annual_rate;type:decimal(10,4)"`
    TotalEarned decimal.Decimal `gorm:"column:total_earnings;type:decimal(30,8)"`
    Status      int8            `gorm:"column:status"` // 1=active,2=matured,3=redeemed
}
```

## Core Code

### `service/finances/buy_service.go` — Purchase (Atomic Transaction)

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

type FinancesBuyService struct {
    db          *gorm.DB
    productRepo *repository.FinancesProductRepo
    posRepo     *repository.FinancesPositionRepo
    orderRepo   *repository.FinancesOrderRepo
    coinRepo    *repository.UserCoinRepo
    locker      *lock.RedisLock
}

// BuyProduct purchases a wealth management product.
// Uses a per-user+product distributed lock to prevent overselling.
func (s *FinancesBuyService) BuyProduct(ctx context.Context,
    userID, productID int64, amountStr string, voucherID int64) error {

    amount, _ := decimal.NewFromString(amountStr)

    // Pre-check outside lock (fast-path rejection)
    product, err := s.productRepo.GetByID(ctx, productID)
    if err != nil {
        return err
    }
    if err := s.validateAmount(amount, product); err != nil {
        return err
    }

    lockKey := fmt.Sprintf("buy_finance:%d:%d", userID, productID)
    return s.locker.TryLock(ctx, lockKey, 15*time.Second, func() error {

        // Re-validate capacity inside lock (prevent oversell under concurrency)
        remaining := product.TotalAmount.Sub(product.AlreadyBought)
        if amount.GreaterThan(remaining) {
            return errors.New("product sold out")
        }

        // Check balance
        coin, err := s.coinRepo.GetByUserItem(ctx, userID, product.ItemID, 1)
        if err != nil {
            return err
        }
        if coin.Usable.LessThan(amount) {
            return errors.New("insufficient balance")
        }

        escrowID := getEscrowAccountID()

        return s.db.Transaction(func(tx *gorm.DB) error {
            // 1. Insert purchase order (snapshot rate at purchase time)
            if err := s.orderRepo.Create(tx, &model.FinancesOrder{
                UserID:     userID,
                ProductID:  productID,
                Amount:     amount,
                ItemID:     product.ItemID,
                AnnualRate: product.AnnualRate, // ← snapshot, not live ref
                Status:     1,
            }); err != nil {
                return err
            }

            // 2. Upsert position (aggregate multiple purchases of same product)
            if err := s.posRepo.Upsert(tx, userID, productID, amount, product.AnnualRate); err != nil {
                return err
            }

            // 3. Transfer: user wallet → platform escrow
            if err := s.coinRepo.DecreaseUsable(tx, userID,    product.ItemID, amount); err != nil {
                return err
            }
            if err := s.coinRepo.IncreaseUsable(tx, escrowID, product.ItemID, amount); err != nil {
                return err
            }

            // 4. Increment product's sold counter
            if err := s.productRepo.IncreaseSold(tx, productID, amount); err != nil {
                return err
            }

            // 5. Mark voucher used (if applicable)
            if voucherID > 0 {
                return s.voucherRepo.MarkUsed(tx, voucherID, userID)
            }
            return nil
        })
    })
}

// CalcProfitSplit converts basis-point trader_profit to decimal ratios.
// trader_profit=10500 → operator 5%, user 95%
// trader_profit=10000 → operator 0%, user 100%
func CalcProfitSplit(traderProfit int) (traderRatio, userRatio decimal.Decimal) {
    bp := decimal.NewFromInt(int64(traderProfit))
    ten4 := decimal.NewFromInt(10000)

    traderRatio = bp.Sub(ten4).Div(ten4).Truncate(4)
    if traderRatio.IsNegative() {
        traderRatio = decimal.Zero
    }
    userRatio = decimal.NewFromInt(1).Sub(traderRatio)
    if userRatio.IsNegative() {
        userRatio = decimal.Zero
    }
    return
}
```

### `service/finances/earning_settler.go` — Daily Earnings Cron

```go
// EarningSettler distributes daily earnings to all active positions.
// Runs once per day via cron scheduler.
type EarningSettler struct {
    db          *gorm.DB
    posRepo     *repository.FinancesPositionRepo
    productRepo *repository.FinancesProductRepo
    coinRepo    *repository.UserCoinRepo
    releaseRepo *repository.EarningReleaseRepo
    logger      *zap.Logger
}

// SettleAll iterates all active positions and distributes earnings.
func (e *EarningSettler) SettleAll(ctx context.Context, date string) {
    positions, err := e.posRepo.GetAllActive(ctx)
    if err != nil {
        e.logger.Error("failed to load positions", zap.Error(err))
        return
    }

    for _, pos := range positions {
        product, err := e.productRepo.GetByID(ctx, pos.ProductID)
        if err != nil {
            continue
        }

        // daily_rate = annual_rate / 365
        dailyRate   := pos.AnnualRate.Div(decimal.NewFromInt(365)).Truncate(8)
        grossEarning := pos.Amount.Mul(dailyRate).Truncate(8)

        if grossEarning.Equal(decimal.Zero) {
            continue
        }

        traderRatio, userRatio := CalcProfitSplit(product.TraderProfit)
        userEarning   := grossEarning.Mul(userRatio).Truncate(8)
        traderEarning := grossEarning.Mul(traderRatio).Truncate(8)

        err = e.db.Transaction(func(tx *gorm.DB) error {
            if err := e.coinRepo.IncreaseUsable(tx, pos.UserID,          pos.ItemID, userEarning); err != nil {
                return err
            }
            if err := e.coinRepo.IncreaseUsable(tx, product.OperatorID, pos.ItemID, traderEarning); err != nil {
                return err
            }
            return e.releaseRepo.Record(tx, pos.PosID, userEarning, date)
        })
        if err != nil {
            e.logger.Error("earning settlement failed",
                zap.Int64("pos_id", pos.PosID), zap.Error(err))
        }
    }
}
```

## Process Summary

**Purchase Flow**
1. Handler validates amount range (min/max), balance, and KYC level
2. Redis lock acquired on `buy_finance:{userID}:{productID}` — serializes concurrent purchases
3. Inside lock: product remaining capacity re-validated (prevents TOCTOU oversell)
4. DB transaction: insert `FinancesOrder` (with `annual_rate` snapshot) → upsert position → `DecreaseUsable(user)` + `IncreaseUsable(escrow)` → `IncreaseSold` on product → mark voucher used (if any)

**Rate Snapshot Design**
- `annual_rate` is stored in the position at purchase time, not referenced live from the product
- Admin rate changes apply only to new purchases; existing holders keep their locked-in rate

**Daily Earnings Settlement (cron)**
1. All active positions fetched
2. `daily_rate = annual_rate / 365`; `gross_earning = amount × daily_rate` (truncated)
3. Profit split: `trader_share = gross × traderRatio`; `user_share = gross - trader_share`
4. `traderRatio` derived from `trader_profit` basis points: `(trader_profit - 10000) / 10000`
5. Both credited in a DB transaction; earning release record inserted for audit

**Redemption / Maturity**
1. Position status updated to `matured` or `redeemed`
2. Principal transferred back: `DecreaseUsable(escrow)` + `IncreaseUsable(user)` in one transaction
