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

## Interview Talking Points

**Q: How is the escrow mechanism implemented?**  
A: On order creation, `DecreaseUsable(seller) + IncreaseUsable(escrow)` execute in one transaction. On completion, `DecreaseUsable(escrow) + IncreaseUsable(buyer)`. On cancel, it reverses to seller. The escrow is a system-owned `UserCoin` record.

**Q: What prevents concurrent status changes (e.g., cancel and confirm racing)?**  
A: Every state-mutating operation acquires `RedisLock("otc_order:{orderID}")`. Only one goroutine can transition the order state at a time.

**Q: How are disputes resolved?**  
A: Appealed orders enter a Redis-backed admin queue. Both parties upload evidence via the IM-style order chat. An admin reviews and calls the internal `AdminResolve` API, which triggers the same escrow-release logic as `ConfirmRelease`.
