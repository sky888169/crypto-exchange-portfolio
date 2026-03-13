# Module 03 — Spot Trading

## Business Overview

Full order lifecycle for currency pair trading: limit orders, market orders, iceberg (hidden) orders, and strategy orders. The Go backend validates, locks funds, and submits to a separate matching engine via internal HTTP/gRPC. Results return via callback.

## Business Flow

```
Place Order
     │
     ▼
Validate params + permission + balance
     │
     ▼
Lock funds (freeze in user_coin)
     │
     ▼
Submit to Matching Engine ──► Order Matched ──► Settlement Callback
                                   │                    │
                              Partial Fill          Full Fill
                                   │                    │
                             Update position      Release freeze
                                                  Credit counter-asset
```

## Key Data Models

```go
// model/spot.go

type SpotOrder struct {
    OrderID     string          `gorm:"primaryKey;column:order_id"`
    UserID      int64           `gorm:"column:user_id;index"`
    ChannelID   int64           `gorm:"column:channel_id"`
    SymbolID    int64           `gorm:"column:symbol_id"`
    Direction   int8            `gorm:"column:direction"`   // 1=buy, 2=sell
    TradeType   int8            `gorm:"column:trade_type"`  // 1=limit, 2=market
    Price       decimal.Decimal `gorm:"column:price;type:decimal(30,8)"`
    Amount      decimal.Decimal `gorm:"column:amount;type:decimal(30,8)"`
    FilledAmt   decimal.Decimal `gorm:"column:filled_amount;type:decimal(30,8)"`
    Status      int8            `gorm:"column:status"` // 1=pending,2=partial,3=filled,4=cancelled
    CreatedAt   int64           `gorm:"column:created_at;autoCreateTime"`
}

type SymbolConfig struct {
    SymbolID       int64  `gorm:"primaryKey;column:symbol_id"`
    Symbol         string `gorm:"column:symbol"`         // e.g. "btc_usdt"
    PricePrecision int    `gorm:"column:price_precision"`
    AmtPrecision   int    `gorm:"column:amount_precision"`
    MinAmount      decimal.Decimal `gorm:"column:min_amount;type:decimal(30,8)"`
    Status         string `gorm:"column:status"` // open/maintain/closed
}
```

## Core Code

### `handler/spot/trade_handler.go`

```go
package handler

import (
    "net/http"
    "github.com/gin-gonic/gin"
    "yourproject/internal/service"
    "yourproject/internal/pkg/response"
)

type SpotTradeHandler struct {
    svc *service.SpotTradeService
}

// AddOrder places a spot limit or market order.
// POST /api/v1/spot/order
func (h *SpotTradeHandler) AddOrder(c *gin.Context) {
    var req struct {
        SymbolID  int64  `json:"symbol_id" binding:"required"`
        Direction int8   `json:"direction" binding:"required,oneof=1 2"`
        TradeType int8   `json:"trade_type" binding:"required,oneof=1 2"`
        Price     string `json:"price"`
        Amount    string `json:"amount" binding:"required"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    userID    := c.GetInt64("user_id")
    channelID := c.GetInt64("channel_id")

    orderID, err := h.svc.PlaceOrder(c.Request.Context(), service.SpotOrderReq{
        UserID:    userID,
        ChannelID: channelID,
        SymbolID:  req.SymbolID,
        Direction: req.Direction,
        TradeType: req.TradeType,
        Price:     req.Price,
        Amount:    req.Amount,
    })
    if err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }
    response.OK(c, gin.H{"order_id": orderID})
}

// CancelOrder cancels a pending spot order and releases frozen funds.
// DELETE /api/v1/spot/order/:order_id
func (h *SpotTradeHandler) CancelOrder(c *gin.Context) {
    orderID := c.Param("order_id")
    userID  := c.GetInt64("user_id")

    if err := h.svc.CancelOrder(c.Request.Context(), userID, orderID); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }
    response.OK(c, nil)
}
```

### `service/spot/trade_service.go` — Order Placement Logic

```go
package service

import (
    "context"
    "errors"
    "fmt"
    "time"

    "github.com/shopspring/decimal"
    "github.com/google/uuid"
    "yourproject/internal/model"
    "yourproject/internal/pkg/lock"
    "yourproject/internal/repository"
)

type SpotTradeService struct {
    db         *gorm.DB
    symbolRepo *repository.SymbolRepo
    coinRepo   *repository.UserCoinRepo
    orderRepo  *repository.SpotOrderRepo
    locker     *lock.RedisLock
    engine     MatchingEngineClient // interface for matching engine
}

type SpotOrderReq struct {
    UserID, ChannelID int64
    SymbolID          int64
    Direction, TradeType int8
    Price, Amount     string
}

// PlaceOrder validates, locks funds, and submits to the matching engine.
func (s *SpotTradeService) PlaceOrder(ctx context.Context, req SpotOrderReq) (string, error) {
    // 1. Load symbol config
    sym, err := s.symbolRepo.GetByID(ctx, req.SymbolID, req.ChannelID)
    if err != nil || sym.Status != "open" {
        return "", errors.New("symbol not available")
    }

    // 2. Parse and truncate price/amount to correct precision (no rounding up)
    price, _ := decimal.NewFromString(req.Price)
    amount, _ := decimal.NewFromString(req.Amount)
    price  = price.Truncate(int32(sym.PricePrecision))
    amount = amount.Truncate(int32(sym.AmtPrecision))

    if amount.LessThan(sym.MinAmount) {
        return "", fmt.Errorf("amount below minimum: %s", sym.MinAmount)
    }

    // 3. Calculate funds to lock
    // Buy: lock quote currency (price × amount)
    // Sell: lock base currency (amount)
    var lockItemID int64
    var lockAmount decimal.Decimal
    if req.Direction == 1 { // buy
        lockItemID = sym.QuoteItemID
        lockAmount = price.Mul(amount)
    } else { // sell
        lockItemID = sym.BaseItemID
        lockAmount = amount
    }

    // 4. Lock funds + submit order atomically
    orderID := uuid.New().String()
    lockKey := fmt.Sprintf("spot_order:%d", req.UserID)

    err = s.locker.TryLock(ctx, lockKey, 10*time.Second, func() error {
        // Re-check balance inside lock
        coin, err := s.coinRepo.GetByUserItem(ctx, req.UserID, lockItemID, 1)
        if err != nil {
            return err
        }
        if coin.Usable.LessThan(lockAmount) {
            return errors.New("insufficient balance")
        }

        return s.db.Transaction(func(tx *gorm.DB) error {
            // Move from usable → frozen
            if err := s.coinRepo.DecreaseUsable(tx, req.UserID, lockItemID, lockAmount); err != nil {
                return err
            }
            if err := s.coinRepo.IncreaseFrozen(tx, req.UserID, lockItemID, lockAmount); err != nil {
                return err
            }
            // Save order record
            return s.orderRepo.Create(tx, &model.SpotOrder{
                OrderID:   orderID,
                UserID:    req.UserID,
                ChannelID: req.ChannelID,
                SymbolID:  req.SymbolID,
                Direction: req.Direction,
                TradeType: req.TradeType,
                Price:     price,
                Amount:    amount,
                Status:    1,
            })
        })
    })
    if err != nil {
        return "", err
    }

    // 5. Submit to matching engine (outside lock — non-blocking)
    go s.engine.SubmitOrder(ctx, orderID, req.SymbolID, req.Direction, req.TradeType, price, amount)

    return orderID, nil
}
```

### `service/spot/iceberg_service.go` — Iceberg (Hidden) Order

```go
// IcebergOrder splits a large order into visible chunks.
// Only `visibleAmount` is shown in the order book at a time.
// When a chunk fills, the next chunk is auto-submitted.
type IcebergService struct {
    tradeSvc *SpotTradeService
    redis    *redis.Client
}

func (s *IcebergService) PlaceIceberg(ctx context.Context,
    userID, symbolID int64, direction int8,
    price, totalAmount, visibleAmount decimal.Decimal) (string, error) {

    if visibleAmount.GreaterThanOrEqual(totalAmount) {
        return "", errors.New("visible amount must be less than total amount")
    }

    icebergID := uuid.New().String()

    // Store iceberg state in Redis (remaining amount, price, params)
    stateKey := fmt.Sprintf("iceberg:%s", icebergID)
    s.redis.HSet(ctx, stateKey,
        "remaining", totalAmount.Sub(visibleAmount).String(),
        "visible",   visibleAmount.String(),
        "price",     price.String(),
        "symbol_id", symbolID,
        "direction", direction,
    )
    s.redis.Expire(ctx, stateKey, 24*time.Hour)

    // Place the first visible chunk
    _, err := s.tradeSvc.PlaceOrder(ctx, SpotOrderReq{
        UserID:    userID,
        SymbolID:  symbolID,
        Direction: direction,
        TradeType: 1, // limit
        Price:     price.String(),
        Amount:    visibleAmount.String(),
    })
    return icebergID, err
}

// OnChunkFilled is called by the settlement callback when a chunk fills.
// Submits the next chunk if remaining > 0.
func (s *IcebergService) OnChunkFilled(ctx context.Context, icebergID string, userID int64) {
    stateKey := fmt.Sprintf("iceberg:%s", icebergID)
    remaining, _ := decimal.NewFromString(s.redis.HGet(ctx, stateKey, "remaining").Val())
    visibleStr := s.redis.HGet(ctx, stateKey, "visible").Val()
    visible, _ := decimal.NewFromString(visibleStr)

    if remaining.LessThanOrEqual(decimal.Zero) {
        s.redis.Del(ctx, stateKey)
        return
    }

    // Next chunk: min(visible, remaining)
    nextChunk := decimal.Min(visible, remaining)
    newRemaining := remaining.Sub(nextChunk)
    s.redis.HSet(ctx, stateKey, "remaining", newRemaining.String())

    // Submit next chunk
    // ...
}
```

## Process Summary

**Standard Order Flow**
1. Handler validates parameters → checks trading permission flag and symbol availability on this channel
2. Price and amount truncated to symbol precision using `decimal.Truncate()` (never rounded up)
3. Lock amount calculated: buy → `price × amount` (quote currency); sell → `amount` (base currency)
4. Redis lock acquired on `spot_order:{userID}` → balance re-checked inside lock
5. DB transaction: `DecreaseUsable` + `IncreaseFrozen` + insert `SpotOrder` record
6. Order submitted to matching engine asynchronously via gRPC
7. On fill callback: frozen funds released, counter-asset credited, order status updated

**Iceberg Order Flow**
1. Total funds locked upfront for the full `totalAmount`
2. Iceberg state (`remaining`, `visible`, `price`) stored in Redis with 24h TTL
3. First visible chunk submitted to order book immediately
4. Each time a chunk fills (callback), `OnChunkFilled()` reads Redis state, submits next chunk (`min(visible, remaining)`)
5. When `remaining = 0`, Redis key deleted and iceberg order fully completed

**Cancel Flow**
1. Cancel request forwarded to matching engine
2. Engine releases frozen funds back to usable balance and updates order status to `cancelled`
