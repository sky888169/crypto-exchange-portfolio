# Module 04 — Contract Trading (Perpetual Futures)

## Business Overview

USDT-margined and coin-margined perpetual futures, plus delivery contracts. Features: market/limit/plan orders, stop-loss/take-profit, funding rate settlement every 8 hours, leverage adjustment, and auto-liquidation.

## Business Flow

```
Open Position
      │
      ▼
Leverage Config → Margin Calc → Submit to Engine
      │
      ▼
Position Filled
      │
      ├── Funding Rate Settlement (every 8h via cron)
      │
      ├── Margin Monitor (background goroutine)
      │   ├─ ratio < warning  → push notification
      │   └─ ratio < liq_threshold → forced close
      │
      └── Close Position → P&L Settlement → credit/debit user_coin
```

## Key Data Models

```go
// model/contract.go

type PositionOrder struct {
    PositionID    int64           `gorm:"primaryKey;column:position_id"`
    UserID        int64           `gorm:"column:user_id;index"`
    SymbolID      int64           `gorm:"column:symbol_id"`
    Direction     int8            `gorm:"column:direction"`      // 1=long, 2=short
    LeverageNum   int             `gorm:"column:leverage_num"`
    EntryPrice    decimal.Decimal `gorm:"column:entry_price;type:decimal(30,8)"`
    Amount        decimal.Decimal `gorm:"column:amount;type:decimal(30,8)"`
    Margin        decimal.Decimal `gorm:"column:margin;type:decimal(30,8)"`
    LiqPrice      decimal.Decimal `gorm:"column:liq_price;type:decimal(30,8)"`
    MarginItemID  int64           `gorm:"column:margin_item_id"` // USDT or coin
    Status        int8            `gorm:"column:status"`         // 1=open, 2=closed, 3=liquidated
}

type PlanOrder struct {
    PlanID       int64           `gorm:"primaryKey"`
    PositionID   int64           `gorm:"column:position_id;index"`
    UserID       int64           `gorm:"column:user_id"`
    TriggerPrice decimal.Decimal `gorm:"column:trigger_price;type:decimal(30,8)"`
    TriggerType  int8            `gorm:"column:trigger_type"` // 1=stop-loss, 2=take-profit
    CloseAmount  decimal.Decimal `gorm:"column:close_amount;type:decimal(30,8)"`
    Status       int8            `gorm:"column:status"`       // 1=pending, 2=triggered, 3=cancelled
}

type FundRate struct {
    ID        int64           `gorm:"primaryKey"`
    SymbolID  int64           `gorm:"column:symbol_id;index"`
    Rate      decimal.Decimal `gorm:"column:rate;type:decimal(16,8)"`
    SettledAt int64           `gorm:"column:settled_at"`
}
```

## Core Code

### `handler/contract/trade_handler.go`

```go
package handler

import (
    "net/http"
    "github.com/gin-gonic/gin"
    "yourproject/internal/service"
    "yourproject/internal/pkg/response"
)

type ContractHandler struct {
    svc *service.ContractService
}

// OpenPosition places a contract open order.
// POST /api/v1/contract/position/open
func (h *ContractHandler) OpenPosition(c *gin.Context) {
    var req struct {
        SymbolID    int64  `json:"symbol_id" binding:"required"`
        Direction   int8   `json:"direction" binding:"required,oneof=1 2"`
        LeverageNum int    `json:"leverage_num" binding:"required,min=1,max=125"`
        OpenType    int8   `json:"open_type" binding:"required,oneof=1 2"` // 1=limit,2=market
        Price       string `json:"price"`
        Amount      string `json:"amount" binding:"required"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    userID    := c.GetInt64("user_id")
    channelID := c.GetInt64("channel_id")

    positionID, err := h.svc.OpenPosition(c.Request.Context(), service.OpenPositionReq{
        UserID:      userID,
        ChannelID:   channelID,
        SymbolID:    req.SymbolID,
        Direction:   req.Direction,
        LeverageNum: req.LeverageNum,
        OpenType:    req.OpenType,
        Price:       req.Price,
        Amount:      req.Amount,
    })
    if err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }
    response.OK(c, gin.H{"position_id": positionID})
}

// AddStopOrder creates a stop-loss or take-profit plan order.
// POST /api/v1/contract/plan/add
func (h *ContractHandler) AddStopOrder(c *gin.Context) {
    var req struct {
        PositionID   int64  `json:"position_id" binding:"required"`
        TriggerPrice string `json:"trigger_price" binding:"required"`
        TriggerType  int8   `json:"trigger_type" binding:"required,oneof=1 2"`
        CloseAmount  string `json:"close_amount" binding:"required"`
    }
    if err := c.ShouldBindJSON(&req); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }

    userID := c.GetInt64("user_id")
    if err := h.svc.AddPlanOrder(c.Request.Context(), userID, req.PositionID,
        req.TriggerPrice, req.TriggerType, req.CloseAmount); err != nil {
        response.Fail(c, http.StatusBadRequest, err.Error())
        return
    }
    response.OK(c, nil)
}

// GetFundingRate returns current funding rate (public, no auth).
// GET /api/v1/contract/funding_rate/:symbol_id
func (h *ContractHandler) GetFundingRate(c *gin.Context) {
    symbolID := c.GetInt64("symbol_id")
    rate, err := h.svc.GetCurrentFundingRate(c.Request.Context(), symbolID)
    if err != nil {
        response.Fail(c, http.StatusNotFound, err.Error())
        return
    }
    response.OK(c, rate)
}
```

### `service/contract/contract_service.go` — Position Management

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

type ContractService struct {
    db          *gorm.DB
    coinRepo    *repository.UserCoinRepo
    posRepo     *repository.PositionRepo
    planRepo    *repository.PlanOrderRepo
    locker      *lock.RedisLock
    calcSvc     *CalculationService
    engine      ContractEngineClient
}

type OpenPositionReq struct {
    UserID, ChannelID int64
    SymbolID          int64
    Direction         int8
    LeverageNum       int
    OpenType          int8
    Price, Amount     string
}

// OpenPosition calculates required margin, locks it, and submits to engine.
func (s *ContractService) OpenPosition(ctx context.Context, req OpenPositionReq) (int64, error) {
    price, _ := decimal.NewFromString(req.Price)
    amount, _ := decimal.NewFromString(req.Amount)

    // notional value = price × amount
    notional := price.Mul(amount)

    // required margin = notional / leverage
    leverage := decimal.NewFromInt(int64(req.LeverageNum))
    requiredMargin := notional.Div(leverage)

    // Add maintenance margin buffer
    maintRate := s.calcSvc.GetMaintenanceRate(req.SymbolID, req.LeverageNum)
    totalRequired := requiredMargin.Add(notional.Mul(maintRate))

    // Pre-calculate liquidation price (shown to user)
    liqPrice := s.calcSvc.CalcLiqPrice(price, req.Direction, req.LeverageNum, maintRate)

    sym, _ := s.symbolRepo.GetByID(ctx, req.SymbolID, req.ChannelID)
    marginItemID := sym.MarginItemID

    lockKey := fmt.Sprintf("contract_order:%d", req.UserID)
    var positionID int64

    err := s.locker.TryLock(ctx, lockKey, 15*time.Second, func() error {
        // Check margin balance inside lock
        coin, err := s.coinRepo.GetByUserItem(ctx, req.UserID, marginItemID, 2) // account_type=2 (contract)
        if err != nil {
            return err
        }
        if coin.Usable.LessThan(totalRequired) {
            return errors.New("insufficient margin")
        }

        return s.db.Transaction(func(tx *gorm.DB) error {
            // Lock margin
            if err := s.coinRepo.DecreaseUsable(tx, req.UserID, marginItemID, totalRequired); err != nil {
                return err
            }
            if err := s.coinRepo.IncreaseFrozen(tx, req.UserID, marginItemID, totalRequired); err != nil {
                return err
            }
            // Create position record
            pos := &model.PositionOrder{
                UserID:       req.UserID,
                SymbolID:     req.SymbolID,
                Direction:    req.Direction,
                LeverageNum:  req.LeverageNum,
                EntryPrice:   price,
                Amount:       amount,
                Margin:       totalRequired,
                LiqPrice:     liqPrice,
                MarginItemID: marginItemID,
                Status:       1,
            }
            if err := s.posRepo.Create(tx, pos); err != nil {
                return err
            }
            positionID = pos.PositionID
            return nil
        })
    })

    if err != nil {
        return 0, err
    }

    // Submit to engine asynchronously
    go s.engine.OpenPosition(ctx, positionID, req.SymbolID, req.OpenType, price, amount)
    return positionID, nil
}
```

### `service/contract/funding_settler.go` — Funding Rate Cron

```go
// FundingSettler runs every 8 hours to settle funding payments
// between long and short position holders.
type FundingSettler struct {
    db      *gorm.DB
    posRepo *repository.PositionRepo
    rateRepo *repository.FundRateRepo
    coinRepo *repository.UserCoinRepo
    logger  *zap.Logger
}

// Settle iterates all open positions for a symbol and applies funding.
// Long pays short when rate > 0; short pays long when rate < 0.
func (f *FundingSettler) Settle(ctx context.Context, symbolID int64) error {
    rate, err := f.rateRepo.GetCurrent(ctx, symbolID)
    if err != nil {
        return err
    }

    positions, err := f.posRepo.GetOpenBySymbol(ctx, symbolID)
    if err != nil {
        return err
    }

    for _, pos := range positions {
        // funding = notional_value × rate
        // notional = entry_price × amount (simplified; use mark price in production)
        notional := pos.EntryPrice.Mul(pos.Amount)
        funding  := notional.Mul(rate.Rate).Truncate(8)

        if funding.Equal(decimal.Zero) {
            continue
        }

        // Long pays when rate > 0; receives when rate < 0
        if pos.Direction == 1 && rate.Rate.IsPositive() {
            funding = funding.Neg() // debit
        } else if pos.Direction == 2 && rate.Rate.IsNegative() {
            funding = funding.Neg() // short pays
        }

        err := f.db.Transaction(func(tx *gorm.DB) error {
            return f.coinRepo.AdjustUsable(tx, pos.UserID, pos.MarginItemID, funding)
        })
        if err != nil {
            f.logger.Error("funding settlement failed",
                zap.Int64("position_id", pos.PositionID),
                zap.Error(err))
        }
    }
    return nil
}
```

## Interview Talking Points

**Q: How is liquidation price calculated?**  
A: `liq_price = entry_price × (1 ± 1/leverage)` adjusted for maintenance margin rate. Computed in `CalculationService.CalcLiqPrice()` using `shopspring/decimal` and stored in `position_order` at creation.

**Q: How does the funding rate mechanism work?**  
A: A `cron.Schedule` goroutine triggers `FundingSettler.Settle()` every 8 hours per symbol. It computes `notional × rate` per position, then credits/debits each user's margin balance in a DB transaction. Long pays short when rate > 0.

**Q: What prevents a position from going into negative margin?**  
A: The margin monitor goroutine continuously calculates `margin_ratio = current_margin / notional`. When ratio < maintenance threshold, it triggers forced liquidation via a market close order to the engine, protecting the platform from bad debt.
