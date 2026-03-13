# Module 06 — Copy Trading

## Business Overview

Allows users to automatically replicate expert traders' positions. Traders configure their profit-sharing ratio; followers' positions mirror the trader's proportionally. Supports dual-position contract (MX) and derivatives (Derivs) copy modes.

## Key Data Models

```go
// model/copytrade.go

type CopyRelation struct {
    ID          int64           `gorm:"primaryKey"`
    UserID      int64           `gorm:"column:user_id;index"`
    TraderID    int64           `gorm:"column:trader_id;index"`
    ChannelID   int64           `gorm:"column:channel_id"`
    AllocAmount decimal.Decimal `gorm:"column:alloc_amount;type:decimal(30,8)"`
    TotalProfit decimal.Decimal `gorm:"column:total_profit;type:decimal(30,8)"`
    Status      string          `gorm:"column:status"` // active/stopped
}

type TraderConf struct {
    TraderID    int64           `gorm:"primaryKey;column:trader_id"`
    ProfitRatio decimal.Decimal `gorm:"column:profit_ratio;type:decimal(8,4)"` // e.g. 0.20 = 20%
    MaxFollowers int            `gorm:"column:max_followers"`
    Status      string          `gorm:"column:status"` // active/inactive
}
```

## Core Code

### `service/copytrade/copy_service.go`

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

type CopyTradeService struct {
    db          *gorm.DB
    coinRepo    *repository.UserCoinRepo
    traderRepo  *repository.TraderConfRepo
    relationRepo *repository.CopyRelationRepo
    locker      *lock.RedisLock
    statsSvc    *StatsService
}

// Subscribe starts copy trading: allocates capital and creates relation.
func (s *CopyTradeService) Subscribe(ctx context.Context,
    userID, traderID int64, allocAmountStr string, channelID int64) error {

    amount, _ := decimal.NewFromString(allocAmountStr)

    // Validate trader is active and accepting followers
    trader, err := s.traderRepo.GetByID(ctx, traderID)
    if err != nil || trader.Status != "active" {
        return errors.New("trader not available")
    }

    // Check follower cap
    current, _ := s.relationRepo.CountFollowers(ctx, traderID)
    if current >= int64(trader.MaxFollowers) {
        return errors.New("trader's follower capacity is full")
    }

    lockKey := fmt.Sprintf("copy_subscribe:%d", userID)
    return s.locker.TryLock(ctx, lockKey, 10*time.Second, func() error {
        return s.db.Transaction(func(tx *gorm.DB) error {
            // Lock allocation from user balance
            if err := s.coinRepo.DecreaseUsable(tx, userID, baseItemID, amount); err != nil {
                return err
            }
            return s.relationRepo.Create(tx, &model.CopyRelation{
                UserID:      userID,
                TraderID:    traderID,
                ChannelID:   channelID,
                AllocAmount: amount,
                Status:      "active",
            })
        })
    })
}

// SettleCopyProfit is called when a copied position closes.
// Splits profit: user gets (1 - profit_ratio), trader gets profit_ratio.
func (s *CopyTradeService) SettleCopyProfit(ctx context.Context,
    relationID int64, followerProfit decimal.Decimal) error {

    relation, err := s.relationRepo.GetByID(ctx, relationID)
    if err != nil {
        return err
    }
    trader, err := s.traderRepo.GetByID(ctx, relation.TraderID)
    if err != nil {
        return err
    }

    // Split profit using decimal precision
    traderShare   := followerProfit.Mul(trader.ProfitRatio).Truncate(8)
    followerShare := followerProfit.Sub(traderShare)

    return s.db.Transaction(func(tx *gorm.DB) error {
        if err := s.coinRepo.IncreaseUsable(tx, relation.UserID,   baseItemID, followerShare); err != nil {
            return err
        }
        if err := s.coinRepo.IncreaseUsable(tx, relation.TraderID, baseItemID, traderShare); err != nil {
            return err
        }
        return s.relationRepo.AddProfit(tx, relationID, followerProfit)
    })
}
```

### `handler/copytrade/trace_handler.go` — Public Discovery

```go
// TraderList returns all copy traders on this channel (public, no auth).
// GET /api/v1/copy/traders
func (h *CopyTradeHandler) TraderList(c *gin.Context) {
    channelID := c.GetInt64("channel_id")
    page, pageSize := getPagination(c)
    sortField := c.Query("sort_field") // roi / followers / win_rate

    traders, err := h.svc.ListTraders(c.Request.Context(), channelID, sortField, page, pageSize)
    if err != nil {
        response.Fail(c, http.StatusInternalServerError, err.Error())
        return
    }
    response.OK(c, traders)
}

// TraderInfo returns trader detail, with follow status if authenticated.
// GET /api/v1/copy/trader/:trader_id
func (h *CopyTradeHandler) TraderInfo(c *gin.Context) {
    traderID  := c.GetInt64("trader_id")
    userID, _ := c.Get("user_id") // may be nil for unauthenticated requests

    isFollow  := false
    isTrader  := false
    if uid, ok := userID.(int64); ok && uid > 0 {
        channelID := c.GetInt64("channel_id")
        isFollow   = h.svc.IsFollowing(c.Request.Context(), uid, traderID, channelID)
        isTrader   = uid == traderID
    }

    info, err := h.svc.GetTraderInfo(c.Request.Context(), traderID, isTrader)
    if err != nil {
        response.Fail(c, http.StatusNotFound, err.Error())
        return
    }
    info.IsFollow = isFollow
    response.OK(c, info)
}
```

## Interview Talking Points

**Q: How are follower orders sized relative to the trader's?**  
A: `follower_size = trader_size × (follower_alloc / trader_total_aum)`. This ratio is computed in the order-mirroring goroutine every time the trader opens a position.

**Q: How is profit sharing settled?**  
A: `SettleCopyProfit()` splits `follower_profit × trader.ProfitRatio` to the trader and the remainder to the follower, both in a single DB transaction using `shopspring/decimal` truncation.

**Q: How is trader privacy handled on the public list?**  
A: The `TraderInfo` handler checks if the requester's `user_id == trader_id`. If so, `isTrader=true` is passed to the service layer, which adds private follower P&L details to the response. Public viewers only see aggregate stats.
