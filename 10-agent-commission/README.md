# Module 10 — Agent Commission & Referral System

## Business Overview

Multi-level referral system. Users generate invite codes, recruit downline users, and earn commissions from their entire downline's trading fees. Supports fee-rebate mode and profit-rebate mode. Commission recovery handles violation clawbacks.

## Key Data Models

```go
// model/commission.go

type UserAgentRelation struct {
    ID         int64 `gorm:"primaryKey"`
    UserID     int64 `gorm:"column:user_id;uniqueIndex"`
    ChannelID  int64 `gorm:"column:channel_id"`
    InviteCode string `gorm:"column:invite_code"`
    // Flattened ancestor chain — O(1) lookup, no recursive joins
    UserLevel1 int64 `gorm:"column:user_level_1"` // direct inviter
    UserLevel2 int64 `gorm:"column:user_level_2"`
    UserLevel3 int64 `gorm:"column:user_level_3"`
    UserLevel4 int64 `gorm:"column:user_level_4"`
    UserLevel5 int64 `gorm:"column:user_level_5"`
}

type CommissionOrder struct {
    ID                 int64           `gorm:"primaryKey"`
    ChannelID          int64           `gorm:"column:channel_id"`
    TradeUserID        int64           `gorm:"column:trade_user_id;index"`
    HigherUserID       int64           `gorm:"column:higher_user_id"`
    TopUserID          int64           `gorm:"column:top_user_id"`
    RebateMode         int8            `gorm:"column:rebate_mode"`  // 1=fee, 2=profit
    BusinessID         int64           `gorm:"column:business_id"`  // spot/contract/otc
    TradeFee           decimal.Decimal `gorm:"column:trade_fee;type:decimal(30,8)"`
    ChannelRebateAmt   decimal.Decimal `gorm:"column:channel_rebate_amount;type:decimal(30,8)"`
    HigherExtractRate  decimal.Decimal `gorm:"column:higher_extract_rate;type:decimal(8,4)"`
    HigherExtractAmt   decimal.Decimal `gorm:"column:higher_extract_amount;type:decimal(30,8)"`
    TradeRebateRate    decimal.Decimal `gorm:"column:trade_rebate_rate;type:decimal(8,4)"`
    TradeRebateAmt     decimal.Decimal `gorm:"column:trade_rebate_amount;type:decimal(30,8)"`
}
```

## Core Code

### `service/commission/relation_service.go` — Hierarchy Initialization

```go
package service

import (
    "context"
    "yourproject/internal/model"
    "yourproject/internal/repository"
)

type AgentRelationService struct {
    relationRepo *repository.AgentRelationRepo
    inviteRepo   *repository.InviteCodeRepo
    confRepo     *repository.ChannelAgentConfRepo
}

// InitRelation is called at user registration to bind the agent chain.
// Stores a flattened ancestor list — enables O(1) commission lookups at trade time.
//
// Example: A invited B, B invited C, C invited D
// D's record: { UserLevel1: C, UserLevel2: B, UserLevel3: A }
func (s *AgentRelationService) InitRelation(ctx context.Context,
    newUserID int64, inviteCode string, channelID int64) error {

    if inviteCode == "" {
        return nil
    }

    // Find the inviter from invite code
    invite, err := s.inviteRepo.GetByCode(ctx, inviteCode, channelID)
    if err != nil {
        return nil // invite code not found — gracefully skip
    }

    inviterID := invite.UserID

    // Load inviter's own ancestor chain
    inviterRelation, _ := s.relationRepo.GetByUserID(ctx, inviterID)

    // Channel config: max commission propagation depth
    maxLevel, _ := s.confRepo.GetMaxLevel(ctx, channelID)
    if maxLevel <= 0 {
        maxLevel = 5
    }

    rel := &model.UserAgentRelation{
        UserID:     newUserID,
        ChannelID:  channelID,
        InviteCode: inviteCode,
        UserLevel1: inviterID, // direct inviter always at level 1
    }

    // Build ancestor chain from inviter's chain, shifted by 1 level
    if inviterRelation != nil {
        levels := []int64{
            inviterRelation.UserLevel1,
            inviterRelation.UserLevel2,
            inviterRelation.UserLevel3,
            inviterRelation.UserLevel4,
        }
        for i, ancestor := range levels {
            if i+2 > maxLevel || ancestor == 0 {
                break
            }
            switch i + 2 {
            case 2:
                rel.UserLevel2 = ancestor
            case 3:
                rel.UserLevel3 = ancestor
            case 4:
                rel.UserLevel4 = ancestor
            case 5:
                rel.UserLevel5 = ancestor
            }
        }
    }

    return s.relationRepo.Create(ctx, rel)
}
```

### `service/commission/distribute_service.go` — Commission Calculation

```go
// CalculateAndRecord calculates commission split for a trade and records it.
// Called after each trade settles.
func (s *CommissionService) CalculateAndRecord(ctx context.Context,
    tradeUserID int64, tradeFee decimal.Decimal, businessID int64, channelID int64) error {

    // Load agent relation for the trader
    relation, err := s.relationRepo.GetByUserID(ctx, tradeUserID)
    if err != nil || relation == nil {
        return nil // no agent chain — skip
    }

    // Channel's commission configuration
    conf, err := s.confRepo.GetByChannel(ctx, channelID)
    if err != nil {
        return err
    }

    // Total rebatable amount = trade_fee × channel_rebate_rate
    chainRebate := tradeFee.Mul(conf.ChannelRebateRate).Truncate(8)

    // Direct superior's share = chain_rebate × higher_extract_rate
    inviteConf, _ := s.inviteConfRepo.GetByUserID(ctx, relation.UserLevel1)
    higherRate     := inviteConf.LowerExtractRate
    higherAmount   := chainRebate.Mul(higherRate).Truncate(8)

    // Self-trade rebate for the trader
    tradeRebateRate  := inviteConf.LowerRebateRate
    tradeRebateAmt   := chainRebate.Mul(tradeRebateRate).Truncate(8)

    order := &model.CommissionOrder{
        ChannelID:        channelID,
        TradeUserID:      tradeUserID,
        HigherUserID:     relation.UserLevel1,
        TopUserID:        relation.UserLevel2, // simplified; top = level2 in 3-level chain
        RebateMode:       1,                   // fee mode
        BusinessID:       businessID,
        TradeFee:         tradeFee,
        ChannelRebateAmt: chainRebate,
        HigherExtractRate: higherRate,
        HigherExtractAmt:  higherAmount,
        TradeRebateRate:   tradeRebateRate,
        TradeRebateAmt:    tradeRebateAmt,
    }

    return s.db.Transaction(func(tx *gorm.DB) error {
        if err := s.orderRepo.Create(tx, order); err != nil {
            return err
        }
        // Create distribution records (status: pending review)
        return s.distRepo.CreateBatch(tx, order)
    })
}
```

### `service/commission/rate_cascade_service.go` — Rate Propagation

```go
// UpdateRateCascade propagates an agent's rate change to all downline invite codes.
// Uses atomic DB increment to avoid lost updates under concurrency.
func (s *CommissionService) UpdateRateCascade(ctx context.Context,
    inviteCode string, newExtractRate, newRebateRate decimal.Decimal) error {

    return s.db.Transaction(func(tx *gorm.DB) error {
        // Update this invite code's config
        if err := s.inviteConfRepo.Update(tx, inviteCode, newExtractRate, newRebateRate); err != nil {
            return err
        }

        // Find all downline codes and adjust proportionally via atomic increment
        downlines, err := s.inviteRepo.GetDownlines(ctx, inviteCode)
        if err != nil {
            return err
        }

        for _, dl := range downlines {
            delta := newRebateRate.Sub(dl.CurrentBaseRate)
            // Atomic: UPDATE SET lower_rebate_rate = lower_rebate_rate + delta
            if err := s.inviteConfRepo.AtomicAdjustRate(tx, dl.InviteCode, delta); err != nil {
                return err
            }
        }
        return nil
    })
}
```

## Interview Talking Points

**Q: How is the multi-level hierarchy stored and queried efficiently?**  
A: Flattened into a single row (`user_level_1` ... `user_level_N`). At trade time, one `SELECT` gives all ancestors — no recursive CTE or self-joins. Ancestor lookup is O(1) regardless of chain depth.

**Q: How are rate changes propagated without lost updates?**  
A: `AtomicAdjustRate` issues `UPDATE SET lower_rebate_rate = lower_rebate_rate + ?` — a single atomic SQL increment. All downline updates run inside one transaction, so either all propagate or none do.

**Q: How does commission recovery work for violations?**  
A: `CommissionRecoveryModel` defines rules by type: (1) compliant ratio, (2) full clawback for violations, (3) rejected-audit recovery. A cron job matches distributed commissions against recovery rules and issues reversal entries.
