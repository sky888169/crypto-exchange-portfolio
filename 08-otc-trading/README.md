# Module 08 — OTC / C2C Trading

## Business Overview

Peer-to-peer over-the-counter trading with escrow protection. Buyers and sellers transact fiat ↔ crypto; the platform holds crypto in escrow until the merchant confirms fiat receipt. Includes IM-style order chat, dispute resolution, and certified merchant management.

## Key Data Models

```go
// model/otc.go

type OTCOrder struct {
    OrderID    int64           `gorm:"primaryKey;column:order_id"`
    BuyUserID  int64           `gorm:"column:buy_user_id;index"`
    SellUserID int64           `gorm:"column:sell_user_id;index"`
    ItemID     int64           `gorm:"column:item_id"`
    Amount     decimal.Decimal `gorm:"column:amount;type:decimal(30,8)"`
    FiatAmount decimal.Decimal `gorm:"column:fiat_amount;type:decimal(20,4)"`
    FiatCur    string          `gorm:"column:fiat_currency"` // CNY, USD, etc.
    Status     int8            `gorm:"column:status"`
    // Status: 1=pending, 2=paid, 3=completed, 4=cancelled, 5=appeal
}
```

## Core Code

### `service/otc/order_service.go` — Order Lifecycle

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

type OTCOrderService struct {
    db         *gorm.DB
    orderRepo  *repository.OTCOrderRepo
    coinRepo   *repository.UserCoinRepo
    msgSvc     *OrderMsgService
    locker     *lock.RedisLock
}

// PlaceOrder locks seller's crypto in escrow, creates the order.
func (s *OTCOrderService) PlaceOrder(ctx context.Context,
    buyUserID, sellUserID, itemID int64, amount decimal.Decimal) (*model.OTCOrder, error) {

    escrowID := getOTCEscrowID()
    lockKey  := fmt.Sprintf("otc_place:%d:%d", sellUserID, itemID)

    var order *model.OTCOrder
    err := s.locker.TryLock(ctx, lockKey, 10*time.Second, func() error {
        // Verify seller has sufficient balance
        coin, err := s.coinRepo.GetByUserItem(ctx, sellUserID, itemID, 1)
        if err != nil || coin.Usable.LessThan(amount) {
            return errors.New("seller insufficient balance")
        }

        return s.db.Transaction(func(tx *gorm.DB) error {
            // Lock seller's crypto: seller → escrow
            if err := s.coinRepo.DecreaseUsable(tx, sellUserID, itemID, amount); err != nil {
                return err
            }
            if err := s.coinRepo.IncreaseUsable(tx, escrowID, itemID, amount); err != nil {
                return err
            }
            order = &model.OTCOrder{
                BuyUserID:  buyUserID,
                SellUserID: sellUserID,
                ItemID:     itemID,
                Amount:     amount,
                Status:     1, // pending payment
            }
            return s.orderRepo.Create(tx, order)
        })
    })
    return order, err
}

// CancelOrder releases escrowed crypto back to seller.
// Only allowed before buyer marks payment sent (status < 2).
func (s *OTCOrderService) CancelOrder(ctx context.Context, orderID, buyUserID int64) error {
    order, err := s.orderRepo.GetByID(ctx, orderID)
    if err != nil {
        return err
    }
    if order.BuyUserID != buyUserID {
        return errors.New("unauthorized")
    }
    if order.Status >= 2 {
        return errors.New("cannot cancel after payment sent")
    }

    lockKey := fmt.Sprintf("otc_order:%d", orderID)
    return s.locker.TryLock(ctx, lockKey, 10*time.Second, func() error {
        escrowID := getOTCEscrowID()
        return s.db.Transaction(func(tx *gorm.DB) error {
            // Release escrow: escrow → seller
            if err := s.coinRepo.DecreaseUsable(tx, escrowID,         order.ItemID, order.Amount); err != nil {
                return err
            }
            if err := s.coinRepo.IncreaseUsable(tx, order.SellUserID, order.ItemID, order.Amount); err != nil {
                return err
            }
            return s.orderRepo.UpdateStatus(tx, orderID, 4) // cancelled
        })
    })
}

// MarkPaid buyer confirms fiat payment sent — notifies merchant.
func (s *OTCOrderService) MarkPaid(ctx context.Context, orderID, buyUserID int64) error {
    order, err := s.orderRepo.GetByID(ctx, orderID)
    if err != nil || order.BuyUserID != buyUserID || order.Status != 1 {
        return errors.New("invalid order state")
    }

    lockKey := fmt.Sprintf("otc_order:%d", orderID)
    return s.locker.TryLock(ctx, lockKey, 5*time.Second, func() error {
        if err := s.orderRepo.UpdateStatus(nil, orderID, 2); err != nil { // paid
            return err
        }
        // Notify merchant via IM
        go s.msgSvc.NotifyMerchantPaymentSent(context.Background(), orderID)
        return nil
    })
}

// ConfirmRelease merchant confirms fiat received → releases crypto to buyer.
func (s *OTCOrderService) ConfirmRelease(ctx context.Context, orderID, sellUserID int64) error {
    order, err := s.orderRepo.GetByID(ctx, orderID)
    if err != nil || order.SellUserID != sellUserID || order.Status != 2 {
        return errors.New("invalid order state")
    }

    lockKey  := fmt.Sprintf("otc_order:%d", orderID)
    escrowID := getOTCEscrowID()

    return s.locker.TryLock(ctx, lockKey, 10*time.Second, func() error {
        return s.db.Transaction(func(tx *gorm.DB) error {
            // Release: escrow → buyer
            if err := s.coinRepo.DecreaseUsable(tx, escrowID,        order.ItemID, order.Amount); err != nil {
                return err
            }
            if err := s.coinRepo.IncreaseUsable(tx, order.BuyUserID, order.ItemID, order.Amount); err != nil {
                return err
            }
            return s.orderRepo.UpdateStatus(tx, orderID, 3) // completed
        })
    })
}

// Appeal files a dispute — escalates to admin review queue.
func (s *OTCOrderService) Appeal(ctx context.Context, orderID, userID int64, reason string) error {
    order, err := s.orderRepo.GetByID(ctx, orderID)
    if err != nil || order.Status != 2 {
        return errors.New("can only appeal after payment sent")
    }
    // Verify requester is part of this order
    if order.BuyUserID != userID && order.SellUserID != userID {
        return errors.New("not your order")
    }

    return s.orderRepo.UpdateStatus(nil, orderID, 5) // appeal
}
```

## Process Summary

**Order Creation**
1. Seller's crypto locked in escrow: `DecreaseUsable(seller)` + `IncreaseUsable(escrow)` in one transaction
2. Order created with status `pending` (waiting for buyer's fiat payment)

**Payment Flow**
1. Buyer completes fiat payment off-platform (bank transfer, WeChat, etc.)
2. Buyer calls `MarkPaid` → order status → `paid`; IM notification sent to merchant

**Release Flow**
1. Merchant verifies fiat receipt → calls `ConfirmRelease`
2. Redis lock acquired on `otc_order:{orderID}` to prevent concurrent state changes
3. DB transaction: `DecreaseUsable(escrow)` + `IncreaseUsable(buyer)` → status → `completed`

**Cancel Flow**
1. Allowed only before buyer marks payment sent (status < `paid`)
2. Redis lock acquired → DB transaction: `DecreaseUsable(escrow)` + `IncreaseUsable(seller)` → status → `cancelled`

**Dispute Flow**
1. Either party calls `Appeal` after payment is marked sent → status → `appeal`
2. Both parties upload evidence via IM-style order chat
3. Admin reviews and resolves via `AdminResolve` API, triggering the same escrow-release logic as `ConfirmRelease` or `Cancel`
