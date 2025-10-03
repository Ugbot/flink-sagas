# ververica-distributed-saga

## Overview

This project is a demo of a distributed SAGA pattern using Apache Flink. 
It simulates a marketplace where buyers can place orders, and sellers can match prices, check availability, and 
approve trades.

On the section `# SAGA Examples` you can find a set of scenarios that demonstrate the SAGA pattern in action, 
including happy paths, partial fulfillment, approval denials, limited availability, and timeouts.

To produce the events, you will use the `transaction-event` and the output will be in the `transaction-output` topic.

All event schemas are defined in the `spec` section below, which describes the structure of each event type.

## How to Run

### Prerequisites

- Docker and Docker Compose installed.

### Setup

Run the following command to start the SAGA demo:

```bash
./up.sh
```

From this moment, the SAGA demo will be running in the background, and you can access the services at:
- **🐿️ Flink UI:** [http://localhost:8081](http://localhost:8081)
- **👁️ AKHQ:** [http://localhost:8085](http://localhost:8085)
- **🛠️ Kafka:** localhost:9092

---

# SAGA Examples

## Scenario 1 - Happy Path

01. **order-created** (requestedQuantity: 100)
02. **price-match-initiated**
03. **price-match-result** (Seller A - matchedQuantity: 50)
04. **price-match-result** (Seller B - matchedQuantity: 30)
05. **price-match-result** (Seller C - matchedQuantity: 20)
06. **availability-check-initiated**
07. **availability-check-result** (Seller A - isAvailable: true)
08. **availability-check-result** (Seller B - isAvailable: true)
09. **availability-check-result** (Seller C - isAvailable: true)
10. **trade-approval-initiated**
11. **trade-approval-result** (Seller A - isApproved: true)
12. **trade-approval-result** (Seller B - isApproved: true)
13. **trade-approval-result** (Seller C - isApproved: true)
14. **trade-initiated** (from: Seller A, to: Buyer, tradeQuantity: 50)
15. **trade-initiated** (from: Seller B, to: Buyer, tradeQuantity: 30)
16. **trade-initiated** (from: Seller C, to: Buyer, tradeQuantity: 20)
17. **trade-executed** (from: Seller A, to: Buyer, executedQuantity: 50)
18. **trade-executed** (from: Seller B, to: Buyer, executedQuantity: 30)
19. **trade-executed** (from: Seller C, to: Buyer, executedQuantity: 20)
20. **order-completed** (totalExecutedQuantity: 100, status: "Completed")

---

## Scenario 2 - Partial Fulfillment Due to Failures

01. **order-created** (requestedQuantity: 100)
02. **price-match-initiated**
03. **price-match-result** (User A - matchedQuantity: 50)
04. **price-match-result** (User B - priceMatched: false)
05. **price-match-result** (User C - matchedQuantity: 30)
06. **price-match-result** (User D - priceMatched: false)
07. **price-match-result** (User E - matchedQuantity: 20)
08. **availability-check-initiated**
09. **availability-check-result** (User A - isAvailable: true)
10. **availability-check-result** (User C - isAvailable: true)
11. **availability-check-result** (User E - isAvailable: true)
12. **trade-approval-initiated**
13. **trade-approval-result** (User A - isApproved: true)
14. **trade-approval-result** (User C - isApproved: true)
15. **trade-approval-result** (User E - isApproved: false) <!-- Failure -->
16. **trade-initiated** (from: User A, to: Buyer, tradeQuantity: 50)
17. **trade-initiated** (from: User C, to: Buyer, tradeQuantity: 30)
18. **trade-executed** (from: User A, to: Buyer, executedQuantity: 50)
19. **trade-executed** (from: User C, to: Buyer, executedQuantity: 30)
20. **order-completed** (totalExecutedQuantity: 80, status: "Partially Fulfilled")

**Explanation**: The buyer's order is partially fulfilled due to a failure in trade approval with User E.

---

## Scenario 3 - Approval Denied

01. **order-created**
02. **price-match-initiated**
03. **price-match-result** (Seller A)
04. **availability-check-initiated**
05. **availability-check-result** (Seller A - isAvailable: true)
06. **trade-approval-initiated**
07. **trade-approval-result** (Seller A - isApproved: false)
08. **order-completed** (totalExecutedQuantity: 0, status: "Failed")

**Explanation**: The trade is not approved due to compliance or risk management reasons, leading to a failed order.

---

## Scenario 4 - Limited Availability

01. **order-created** (requestedQuantity: 100)
02. **price-match-initiated**
03. **price-match-result** (Seller A - matchedQuantity: 60)
04. **price-match-result** (Seller B - priceMatched: false)
05. **availability-check-initiated**
06. **availability-check-result** (Seller A - availableQuantity: 50, isAvailable: true)
07. **trade-approval-initiated**
08. **trade-approval-result** (Seller A - isApproved: true)
09. **trade-initiated** (from: Seller A, to: Buyer, tradeQuantity: 50)
10. **trade-executed** (from: Seller A, to: Buyer, executedQuantity: 50)
11. **order-completed** (totalExecutedQuantity: 50, status: "Partially Fulfilled")

**Explanation**: Only part of the buyer's order is fulfilled due to limited stock availability from Seller A.

---

## Scenario 5 - Timeout Occurs After Successful Trade Execution

01. **order-created**
02. **price-match-initiated**
03. **price-match-result** (Seller A)
04. **availability-check-initiated** // retryable
05. **availability-check-result** (Seller A - isAvailable: true)
06. **trade-approval-initiated**
07. **trade-approval-result** (Seller A - isApproved: true)
08. **trade-initiated** (from: Seller A, to: Buyer, tradeQuantity: 100)
09. **trade-executed** (from: Seller A, to: Buyer, executedQuantity: 100)
10. **Timeout Occurs Before Completion Confirmation**
11. **transaction-rollback** (from: Buyer, to: Seller A, rollbackQuantity: 100, reason: "Timeout during trade
    completion")
12. **order-completed** (totalExecutedQuantity: 0, status: "Failed due to Timeout")

**Explanation**: The trade was executed but failed to complete due to a timeout, necessitating a rollback.


```mermaid
stateDiagram-v2
    [*] --> OrderCreated
    OrderCreated --> PriceMatching : price-match-initiated
    PriceMatching --> PriceMatching : price-match-result (priceMatched false)
    PriceMatching --> AvailabilityChecking : price-match-result (priceMatched true)
    AvailabilityChecking --> AvailabilityChecking : availability-check-result (isAvailable false)
    AvailabilityChecking --> TradeApproval : availability-check-result (isAvailable true)
    TradeApproval --> TradeApproval : trade-approval-result (isApproved false)
    TradeApproval --> TradeInitiation : trade-approval-result (isApproved true)
    TradeInitiation --> TradeExecution : trade-initiated
    TradeExecution --> TradeExecution : trade-executed (partial execution)
    TradeExecution --> OrderCompleted : trade-executed (full execution)
    TradeExecution --> TransactionRollback : transaction-rollback
    TradeInitiation --> TransactionRollback : trade-initiated
    TransactionRollback --> OrderCompleted : order-completed (status 'Failed' or 'Failed due to Timeout')
    OrderCompleted --> [*]
```

---

# Spec

## order-created

Emitted when an order (buy or sell) is created in the system.

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"order-created"`.
    - **orderId**:
        - Type: `String`
        - Description: A unique identifier for the order.
    - **userId**:
        - Type: `String`
        - Description: Identifier of the user who initiated the order.
    - **requestedQuantity**:
        - Type: `Integer`
        - Description: The number of units the buyer/seller wants to trade.
    - **priceLimit**:
        - Type: `Decimal`
        - Description: The maximum price the buyer is willing to pay or the minimum price the seller is willing to
          accept.
    - **side**:
        - Type: `String`
        - Description: Indicates whether the order is a `"buy"` or `"sell"`.
    - **status**:
        - Type: `String`
        - Description: The initial status of the order, usually `"pending"`.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when the order was created.

```json
{
  "event": "order-created",
  "orderId": "12345",
  "userId": "user_001",
  "requestedQuantity": 100,
  "priceLimit": 101,
  "side": "buy",
  "status": "pending",
  "timestamp": "2024-10-03T10:00:00Z"
}
```

```json
{
  "event": "order-created",
  "orderId": "12345",
  "userId": "user_001",
  "requestedQuantity": 100,
  "priceLimit": 101,
  "side": "sell",
  "status": "pending",
  "timestamp": "2024-10-03T10:00:00Z"
}
```

---

## price-match-initiated

Emitted when the system begins matching the buyer’s requested price with available users (or vice versa).

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"price-match-initiated"`.
    - **orderId**:
        - Type: `String`
        - Description: The unique identifier for the order.
    - **users**:
        - Type: `Array<String>`
        - Description: A list of user IDs involved in the price matching process.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when price matching was initiated.

```json
{
  "event": "price-match-initiated",
  "orderId": "12345",
  "users": [
    "user_A",
    "user_B",
    "user_C"
  ],
  "timestamp": "2024-10-03T10:01:00Z"
}
```

---

## price-match-result

Emitted when price matching completes for a particular transaction.

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"price-match-result"`.
    - **orderId**:
        - Type: `String`
        - Description: The unique identifier for the order.
    - **userId**:
        - Type: `String`
        - Description: Identifier for the user who offered the price.
    - **priceOffered**:
        - Type: `Decimal`
        - Description: The price per unit offered by the user.
    - **priceMatched**:
        - Type: `Boolean`
        - Description: Indicates whether the user's price matches the buyer's limit (or vice versa).
    - **matchedQuantity**:
        - Type: `Integer`
        - Description: The number of units matched for this user.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when price matching for this user was completed.

```json
{
  "event": "price-match-result",
  "orderId": "12345",
  "userId": "user_A",
  "priceOffered": 100,
  "priceMatched": true,
  "matchedQuantity": 50,
  "timestamp": "2024-10-03T10:01:30Z"
}
```

---

## availability-check-initiated

Emitted when the system starts checking availability for a specific user's stock.

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"availability-check-initiated"`.
    - **orderId**:
        - Type: `String`
        - Description: The unique identifier for the order.
    - **userId**:
        - Type: `String`
        - Description: The identifier of the user whose availability is being checked.
    - **requestedQuantity**:
        - Type: `Integer`
        - Description: The number of units requested from this user.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when the availability check started.

```json
{
  "event": "availability-check-initiated",
  "orderId": "12345",
  "userId": "user_A",
  "requestedQuantity": 50,
  "timestamp": "2024-10-03T10:02:00Z"
}
```

---

## availability-check-result

Emitted when the system completes checking the availability of stock from a user.

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"availability-check-result"`.
    - **orderId**:
        - Type: `String`
        - Description: The unique identifier for the order.
    - **userId**:
        - Type: `String`
        - Description: The identifier of the user whose availability was checked.
    - **availableQuantity**:
        - Type: `Integer`
        - Description: The number of units the user has available.
    - **isAvailable**:
        - Type: `Boolean`
        - Description: Indicates whether the user has sufficient stock to fulfill the requested quantity.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when the availability check result was known.

```json
{
  "event": "availability-check-result",
  "orderId": "12345",
  "userId": "user_A",
  "availableQuantity": 50,
  "isAvailable": true,
  "timestamp": "2024-10-03T10:02:30Z"
}
```

---

## trade-approval-initiated

Emitted when the system starts the trade approval process for a transaction.

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"trade-approval-initiated"`.
    - **orderId**:
        - Type: `String`
        - Description: The unique identifier for the order.
    - **userId**:
        - Type: `String`
        - Description: The identifier of the user being checked for approval.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when the trade approval process started.

```json
{
  "event": "trade-approval-initiated",
  "orderId": "12345",
  "userId": "user_A",
  "timestamp": "2024-10-03T10:03:00Z"
}
```

---

## trade-approval-result

Emitted when the system finishes the trade approval process for a transaction.

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"trade-approval-result"`.
    - **orderId**:
        - Type: `String`
        - Description: The unique identifier for the order.
    - **userId**:
        - Type: `String`
        - Description: The identifier of the user who underwent the trade approval process.
    - **isApproved**:
        - Type: `Boolean`
        - Description: Indicates whether the trade was approved.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when the approval result was known.

```json
{
  "event": "trade-approval-result",
  "orderId": "12345",
  "userId": "user_A",
  "isApproved": true,
  "timestamp": "2024-10-03T10:03:30Z"
}
```

---

## trade-initiated

Emitted when a trade agreement is initiated between buyer and seller.

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"trade-initiated"`.
    - **orderId**:
        - Type: `String`
        - Description: Unique identifier for the order.
    - **from**:
        - Type: `String`
        - Description: Identifier of the **seller** (assets are transferred from).
    - **to**:
        - Type: `String`
        - Description: Identifier of the **buyer** (assets are transferred to).
    - **tradeQuantity**:
        - Type: `Integer`
        - Description: The number of units agreed to trade.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when the trade was initiated.

```json
{
  "event": "trade-initiated",
  "orderId": "12345",
  "from": "user_A",
  // Seller
  "to": "user_001",
  // Buyer
  "tradeQuantity": 50,
  "timestamp": "2024-10-03T10:04:10Z"
}

```

---

## trade-executed

Emitted when a trade is successfully executed and completed.

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"trade-executed"`.
    - **orderId**:
        - Type: `String`
        - Description: Unique identifier for the order.
    - **from**:
        - Type: `String`
        - Description: Identifier of the **seller** (assets are transferred from).
    - **to**:
        - Type: `String`
        - Description: Identifier of the **buyer** (assets are transferred to).
    - **executedQuantity**:
        - Type: `Integer`
        - Description: The number of units successfully traded.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when the trade was executed

```json
{
  "event": "trade-executed",
  "orderId": "12345",
  "from": "user_A",
  // Seller
  "to": "user_001",
  // Buyer
  "executedQuantity": 50,
  "timestamp": "2024-10-03T10:04:20Z"
}
```

---

## transaction-rollback

Emitted when a trade or transaction is rolled back due to a failure or timeout.

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"transaction-rollback"`.
    - **orderId**:
        - Type: `String`
        - Description: Unique identifier for the order.
    - **from**:
        - Type: `String`
        - Description: Identifier of the user initiating the rollback (**buyer**).
    - **to**:
        - Type: `String`
        - Description: Identifier of the user receiving the assets back (**seller**).
    - **rollbackQuantity**:
        - Type: `Integer`
        - Description: The number of units rolled back.
    - **reason**:
        - Type: `String`
        - Description: The reason for the rollback.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when the rollback was initiated.

```json
{
  "event": "transaction-rollback",
  "orderId": "12345",
  "from": "user_001",
  // Buyer initiating the rollback
  "to": "user_A",
  // Seller receiving the assets back
  "rollbackQuantity": 100,
  "reason": "Timeout during trade completion",
  "timestamp": "2024-10-03T10:05:45Z"
}

```

---

## order-completed

Emitted when the entire order process is completed (either fully or partially).

- **Fields**:
    - **event**:
        - Type: `String`
        - Description: The event type, always `"order-completed"`.
    - **orderId**:
        - Type: `String`
        - Description: The unique identifier for the order.
    - **totalExecutedQuantity**:
        - Type: `Integer`
        - Description: The total number of units that were successfully traded.
    - **status**:
        - Type: `String`
        - Description: The final status of the order. Possible values: `"Completed"`, `"Partially Fulfilled"`,
          `"Failed"`, `"Failed due to Timeout"`.
    - **timestamp**:
        - Type: `DateTime`
        - Description: The time when the order was fully completed.

```json
{
  "event": "order-completed",
  "orderId": "12345",
  "totalExecutedQuantity": 50,
  "status": "Partially Fulfilled",
  "timestamp": "2024-10-03T10:05:30Z"
}
```
