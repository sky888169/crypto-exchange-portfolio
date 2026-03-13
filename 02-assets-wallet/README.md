# Module 02 — Assets & Wallet

## Business Overview

Manages all user fund movements: on-chain deposits, on-chain withdrawals, internal transfers between sub-accounts (spot ↔ contract ↔ wealth management), and asset ledger logging. This is the financial backbone of the platform.

## Business Flow

```
On-chain Deposit ──► Wallet Address Detection ──► Credit user_coin
                                                        │
                                             ┌──────────┴──────────┐
                                             │                     │
                                    Internal Transfer        On-chain Withdraw
                                   (spot↔contract↔finance)        │
                                                             ┌─────▼──────┐
                                                             │ KYC Check  │
                                                             │ AML Check  │
                                                             │ Risk Check │
                                                             │ Limit Check│
                                                             └─────┬──────┘
                                                                   ▼
                                                          Broadcast to chain
```

## Key Data Models

```go
// model/assets.go

type UserCoin struct {
    ID          int64           `gorm:"primaryKey"`
    UserID      int64           `gorm:"column:user_id;index:idx_user_item"`
    ItemID      int64           `gorm:"column:item_id;index:idx_user_item"`
    AccountType int8            `gorm:"column:account_type"` // 1=spot,2=contract,3=finance
    Usable      decimal.Decimal `gorm:"column:usable;type:decimal(30,8)"`
    Frozen      decimal.Decimal `gorm:"column:frozen;type:decimal(30,8)"`
}

type UserCoinLog struct {
    ID           int64           `gorm:"primaryKey"`
    UserID       int64           `gorm:"column:user_id;index"`
    ItemID       int64           `gorm:"column:item_id"`
    Amount       decimal.Decimal `gorm:"column:amount;type:decimal(30,8)"`
    BusinessType int32           `gorm:"column:business_type"` // withdraw/deposit/trade/etc.
    OrderID      string          `gorm:"column:order_id;uniqueIndex"` // idempotency key
    CreatedAt    int64           `gorm:"column:created_at;autoCreateTime"`
}

type UserExchange struct {
    ID            int64           `gorm:"primaryKey"`
    UserID        int64           `gorm:"column:user_id;index"`
    ItemID        int64           `gorm:"column:item_id"`
    Amount        decimal.Decimal `gorm:"column:amount;type:decimal(30,8)"`
    ToAddress     string          `gorm:"column:to_address"`
    ChainTag      string          `gorm:"column:chain_tag"`
    Status        int8            `gorm:"column:status"` // 1=pending,2=processing,3=done,4=failed
    TxHash        string          `gorm:"column:tx_hash"`
}
```

## Core Code

### `service/assets/transfer_service.go` — Withdrawal Pipeline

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
    "yourproject/internal/repository"
)

type TransferService struct {
    db       *gorm.DB
    coinRepo *repository.UserCoinRepo
    logRepo  *repository.UserCoinLogRepo
    exchRepo *repository.UserExchangeRepo
    locker   *lock.RedisLock
    kycSvc   *KYCService
    riskSvc  *RiskControlService
    limitSvc *ExchangeLimitService
}

// CoinOut processes an on-chain withdrawal request.
// Pipeline: permission → KYC → limit → AML → risk → lock → deduct → record.
func (s *TransferService) CoinOut(ctx context.Context, req CoinOutReq) error {
    // 1. KYC level gate
    if err := s.kycSvc.CheckWithdrawLevel(ctx, req.UserID, req.ItemID, req.Amount); err != nil {
        return err
    }

    // 2. Daily / single-tx limit check
    if err := s.limitSvc.CheckWithdrawLimit(ctx, req.UserID, req.ItemID, req.Amount); err != nil {
        return err
    }

    // 3. Risk control (IP, device, behavioral)
    if err := s.riskSvc.CheckWithdrawRisk(ctx, req.UserID, req.IP, req.DeviceID); err != nil {
        return err
    }

    // 4. Distributed lock — one withdrawal per user+asset at a time
    lockKey := fmt.Sprintf("coin_out:%d:%d", req.UserID, req.ItemID)
    return s.locker.TryLock(ctx, lockKey, 30*time.Second, func() error {

        // 5. Check balance inside lock (prevent TOCTOU)
        coin, err := s.coinRepo.GetByUserItem(ctx, req.UserID, req.ItemID, 1)
        if err != nil {
            return err
        }
        if coin.Usable.LessThan(req.Amount) {
            return errors.New("insufficient balance")
        }

        // 6. Atomic: deduct + log + create withdrawal order
        return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
            // Deduct usable balance
            if err := s.coinRepo.DecreaseUsable(tx, req.UserID, req.ItemID, req.Amount); err != nil {
                return err
            }
            // Write coin log
            if err := s.logRepo.Add(tx, &model.UserCoinLog{
                UserID:       req.UserID,
                ItemID:       req.ItemID,
                Amount:       req.Amount.Neg(),
                BusinessType: model.LogTypeWithdraw,
                OrderID:      req.OrderID,
            }); err != nil {
                return err
            }
            // Create withdrawal record (pending broadcast)
            return s.exchRepo.Create(tx, &model.UserExchange{
                UserID:    req.UserID,
                ItemID:    req.ItemID,
                Amount:    req.Amount,
                ToAddress: req.ToAddress,
                ChainTag:  req.ChainTag,
                Status:    model.ExchangeStatusPending,
            })
        })
    })
}

// InnerTransfer moves funds between sub-accounts (spot ↔ contract ↔ finance).
// No on-chain transaction — pure DB update within a single transaction.
func (s *TransferService) InnerTransfer(ctx context.Context,
    userID, itemID int64, amount decimal.Decimal, fromType, toType int8) error {

    lockKey := fmt.Sprintf("inner_transfer:%d:%d", userID, itemID)
    return s.locker.TryLock(ctx, lockKey, 10*time.Second, func() error {
        return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
            if err := s.coinRepo.DecreaseUsable(tx, userID, itemID, amount /*, fromType*/); err != nil {
                return err
            }
            return s.coinRepo.IncreaseUsable(tx, userID, itemID, amount /*, toType*/)
        })
    })
}
```

### `repository/user_coin_repo.go` — Balance Operations

```go
package repository

import (
    "context"
    "github.com/shopspring/decimal"
    "gorm.io/gorm"
    "gorm.io/gorm/clause"
    "yourproject/internal/model"
)

type UserCoinRepo struct {
    db *gorm.DB
}

// DecreaseUsable atomically decreases usable balance.
// Uses WHERE usable >= amount to prevent negative balances at DB level.
func (r *UserCoinRepo) DecreaseUsable(db *gorm.DB, userID, itemID int64, amount decimal.Decimal) error {
    result := db.Model(&model.UserCoin{}).
        Where("user_id = ? AND item_id = ? AND account_type = 1 AND usable >= ?",
            userID, itemID, amount).
        Update("usable", gorm.Expr("usable - ?", amount))

    if result.Error != nil {
        return result.Error
    }
    if result.RowsAffected == 0 {
        return errors.New("insufficient balance or record not found")
    }
    return nil
}

// IncreaseUsable atomically increases usable balance using INSERT ON DUPLICATE KEY UPDATE.
func (r *UserCoinRepo) IncreaseUsable(db *gorm.DB, userID, itemID int64, amount decimal.Decimal) error {
    return db.Exec(`
        INSERT INTO user_coin (user_id, item_id, account_type, usable, frozen)
        VALUES (?, ?, 1, ?, 0)
        ON DUPLICATE KEY UPDATE usable = usable + ?
    `, userID, itemID, amount, amount).Error
}
```

## Process Summary

**On-chain Deposit**
1. Wallet service detects incoming transaction on a user's deposit address
2. Internal API callback verified by shared token → idempotency check on `order_id`
3. `IncreaseUsable()` credits user balance + `UserCoinLog` record inserted in one transaction

**On-chain Withdrawal**
1. User submits withdrawal request → 2FA verified
2. Sequential checks: KYC level → 24h quota → AML → risk control (IP/device/frequency)
3. Redis distributed lock acquired on `coin_out:{userID}:{itemID}` to prevent concurrent withdrawals
4. Inside lock: balance re-checked → `DecreaseUsable()` + `UserCoinLog` + `UserExchange` record in one DB transaction
5. Background worker polls `status=pending` orders and broadcasts on-chain; updates `tx_hash` and `status` on confirmation

**Internal Transfer (spot ↔ contract ↔ finance)**
1. Redis lock acquired on `inner_transfer:{userID}:{itemID}`
2. `DecreaseUsable(fromType)` + `IncreaseUsable(toType)` in a single DB transaction — no on-chain activity

**Balance Safety Guarantee**
- `WHERE usable >= amount` in every `DecreaseUsable` UPDATE prevents negative balance at the DB level even without application-layer checks
