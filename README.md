# Crypto Exchange Platform — Backend Portfolio

> **Tech Stack**: Go 1.22 · Gin Web Framework · GORM · MySQL (Multi-DB) · Redis · RabbitMQ  
> **Architecture**: Modular monolith with domain separation  
> **Scale**: 16+ business domains · RESTful APIs · High-concurrency financial systems

This repository is a curated showcase of the backend codebase for a full-featured **cryptocurrency exchange and wealth management platform**, rewritten in Go. Each directory represents a major business domain with its design rationale, core data models, and key code.

---

## Module Index

| # | Module | Description |
|---|--------|-------------|
| 01 | [user-center](./01-user-center/) | Registration, login, security, KYC identity verification |
| 02 | [assets-wallet](./02-assets-wallet/) | Deposit, withdrawal, on-chain transfer, internal fund routing |
| 03 | [spot-trading](./03-spot-trading/) | Limit/market orders, iceberg orders, strategy orders |
| 04 | [contract-trading](./04-contract-trading/) | Perpetual futures, delivery contracts, stop-loss/take-profit |
| 05 | [leverage-trading](./05-leverage-trading/) | Cross/isolated margin, borrow & repay |
| 06 | [copy-trading](./06-copy-trading/) | Trader subscription, profit-sharing, follower management |
| 07 | [wealth-management](./07-wealth-management/) | Fixed/flexible/quant/ICO/DeFi products, earnings distribution |
| 08 | [otc-trading](./08-otc-trading/) | C2C OTC orders, merchant management, dispute resolution |
| 09 | [third-party-payment](./09-third-party-payment/) | Fiat on-ramp, AlchemyPay and multi-provider integration |
| 10 | [agent-commission](./10-agent-commission/) | Multi-level referral, rebate calculation, commission distribution |
| 11 | [collateral-lending](./11-collateral-lending/) | Crypto-backed loans, liquidation logic |
| 12 | [aml-risk-control](./12-aml-risk-control/) | AML proof of funds, asset freeze, behavioral risk engine |
| 13 | [community-bbs](./13-community-bbs/) | Social posts, comments, likes, topic discovery |
| 14 | [payroll-batch-payout](./14-payroll-batch-payout/) | Enterprise bulk crypto payouts |
| 15 | [operations-config](./15-operations-config/) | Multi-tenant white-label config, feature flags, i18n |
| 16 | [internal-api](./16-internal-api/) | Inter-service internal APIs for assets, swap, KYC, etc. |

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────┐
│                   Gin HTTP Router                        │
│            /api/v1/{domain}/{action}                     │
└────────────────────────┬────────────────────────────────┘
                         │
          ┌──────────────▼──────────────┐
          │    Handler → Service → Repo  │
          │   (Controller → Logic → DB)  │
          └──────────────┬──────────────┘
                         │
     ┌───────────────────┼──────────────────────┐
     │                   │                      │
┌────▼────┐       ┌──────▼──────┐       ┌──────▼──────┐
│  MySQL  │       │    Redis    │       │  RabbitMQ   │
│(5 DBs)  │       │  (Cache +   │       │  (Async     │
│ main    │       │  Distrib.   │       │   Tasks)    │
│ suser   │       │   Locks)    │       └─────────────┘
│commission│      └─────────────┘
│copytrade │
│secretotc │
└──────────┘
```

### Key Cross-Cutting Patterns

- **Distributed Locks** (`redis.SetNX`) — prevent race conditions on critical writes
- **DB Transactions** (`db.Transaction(func(tx *gorm.DB) error {...})`) — atomic multi-table operations
- **Decimal Precision** (`shopspring/decimal`) — all financial calculations use arbitrary-precision decimal
- **Multi-tenant** — every config and query is scoped by `channelID`
- **Permission Middleware** — fine-grained business-level permission flags via JWT + Redis
- **Time-point Snapshots** — rates and configs stored at order creation time to prevent drift

---

## Project Structure

```
.
├── cmd/
│   └── server/main.go          # Entry point
├── internal/
│   ├── handler/                # HTTP handlers (Gin)
│   ├── service/                # Business logic
│   ├── repository/             # DB access (GORM)
│   ├── model/                  # GORM models
│   ├── middleware/             # Auth, logging, rate-limit
│   └── pkg/
│       ├── decimal/            # Precision math helpers
│       ├── lock/               # Distributed lock
│       └── response/           # Unified API response
├── config/
│   └── config.go
└── go.mod
```

---

## Running the Project

```bash
go mod tidy
go run cmd/server/main.go

# Example endpoints
POST /api/v1/user/register
POST /api/v1/user/login
POST /api/v1/spot/order
POST /api/v1/contract/order
```
