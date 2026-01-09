
<img width="1536" height="1024" alt="Optimistic Locking" src="https://github.com/user-attachments/assets/73080920-8a1d-40dc-a2ce-6df6170f21a5" />
# Preventing Over-Selling in E-commerce Systems

## Table of Contents
- [[Overview](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#overview)](#overview)
- [[The Problem](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#the-problem)](#the-problem)
- [[Solution Approaches](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#solution-approaches)](#solution-approaches)
- [[Implementation with Optimistic Locking](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#implementation-with-optimistic-locking)](#implementation-with-optimistic-locking)
- [[Complete Go + PostgreSQL Example](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#complete-go--postgresql-example)](#complete-go--postgresql-example)
- [[Testing Concurrent Scenarios](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#testing-concurrent-scenarios)](#testing-concurrent-scenarios)
- [[Best Practices](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#best-practices)](#best-practices)
- [[Performance Considerations](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#performance-considerations)](#performance-considerations)

---

## Overview

Over-selling occurs when an e-commerce system allows more orders for a product than available stock. This happens due to race conditions in concurrent environments where multiple customers attempt to purchase the same item simultaneously.

**Example Scenario:**
- Product has 1 unit in stock
- Customer A and Customer B both view the product page (both see 1 available)
- Both click "Buy Now" at nearly the same time
- Without proper concurrency control, both orders may succeed → over-selling!

---

## The Problem

### Race Condition Illustration

```
Time    Customer A              Database (Stock=1)          Customer B
----    ----------              ------------------          ----------
T1      Read stock (1)          Stock = 1                   
T2                              Stock = 1                   Read stock (1)
T3      Check: 1 >= 1 ✓         Stock = 1
T4                              Stock = 1                   Check: 1 >= 1 ✓
T5      Update: stock = 0       Stock = 0                   
T6                              Stock = -1 ❌               Update: stock = -1
```

**Result:** Both customers got the product, but we only had 1 in stock!

---

## Solution Approaches

### 1. Pessimistic Locking
Lock the row during the entire transaction. Other transactions must wait.

**Pros:** 
- Guaranteed consistency
- Simple logic

**Cons:**
- Performance bottleneck
- Reduced throughput
- Potential deadlocks

### 2. Optimistic Locking ⭐ (Recommended)
Use a version number to detect concurrent modifications. Retry on conflicts.

**Pros:**
- Better performance under normal load
- No locks held
- Scales well with moderate concurrency

**Cons:**
- More complex error handling
- Poor performance under very high contention
- Requires retry logic

### 3. Database Constraints
Use CHECK constraints to enforce stock >= 0.

**Pros:**
- Last line of defense
- Simple to implement

**Cons:**
- Doesn't prevent the race condition
- Just makes it fail safely

---

## Implementation with Optimistic Locking

### Database Schema

```sql
CREATE TABLE products (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    sku VARCHAR(100) UNIQUE NOT NULL,
    stock INTEGER NOT NULL DEFAULT 0,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    -- Safety constraint: prevent negative stock
    CHECK (stock >= 0)
);

CREATE INDEX idx_products_sku ON products(sku);
```

### How Optimistic Locking Works

```
1. Read product with current version number
   SELECT stock, version FROM products WHERE id = 1;
   → stock=10, version=5

2. Perform business logic validation
   if stock >= requested_quantity:
       proceed
   else:
       return error

3. Update with version check
   UPDATE products 
   SET stock = stock - 3, 
       version = version + 1 
   WHERE id = 1 AND version = 5;

4. Check affected rows
   - If 1 row affected → Success! ✓
   - If 0 rows affected → Version mismatch (retry) 🔄
```

### Concurrent Update Example

```
Time    Customer A                  Database                Customer B
----    ----------                  --------                ----------
T1      Read: stock=1, ver=10       stock=1, ver=10         
T2                                  stock=1, ver=10         Read: stock=1, ver=10
T3      UPDATE ... ver=10           stock=0, ver=11 ✓       
T4                                  stock=0, ver=11         UPDATE ... ver=10 ❌
T5      Success!                    stock=0, ver=11         Version mismatch!
T6                                  stock=0, ver=11         Retry: Read ver=11
T7                                  stock=0, ver=11         Check: 0 < 1 (fail)
T8                                  stock=0, ver=11         Return: Out of stock
```

**Result:** Only Customer A gets the product. Customer B sees accurate "out of stock" message. ✓

---

## Complete Go + PostgreSQL Example

### Project Structure
```
prevent-overselling/
├── main.go
├── stock_manager.go
├── models.go
├── go.mod
└── README.md
```

### models.go
```go
package main

import (
    "errors"
    "time"
)

var (
    ErrVersionMismatch     = errors.New("version mismatch: resource modified by another transaction")
    ErrInsufficientStock   = errors.New("insufficient stock available")
    ErrProductNotFound     = errors.New("product not found")
    ErrInvalidQuantity     = errors.New("quantity must be positive")
)

type Product struct {
    ID        int64     `json:"id"`
    Name      string    `json:"name"`
    SKU       string    `json:"sku"`
    Stock     int       `json:"stock"`
    Version   int64     `json:"version"`
    CreatedAt time.Time `json:"created_at"`
    UpdatedAt time.Time `json:"updated_at"`
}

type ReservationRequest struct {
    ProductID int64 `json:"product_id"`
    Quantity  int   `json:"quantity"`
}

type ReservationResult struct {
    Success     bool      `json:"success"`
    Product     *Product  `json:"product,omitempty"`
    Error       string    `json:"error,omitempty"`
    Attempts    int       `json:"attempts"`
}
```

### stock_manager.go
```go
package main

import (
    "context"
    "database/sql"
    "fmt"
    "log"
    "time"

    _ "github.com/lib/pq"
)

type StockManager struct {
    db *sql.DB
}

func NewStockManager(db *sql.DB) *StockManager {
    return &StockManager{db: db}
}

// InitDB creates the products table with version column
func (sm *StockManager) InitDB(ctx context.Context) error {
    query := `
    CREATE TABLE IF NOT EXISTS products (
        id SERIAL PRIMARY KEY,
        name VARCHAR(255) NOT NULL,
        sku VARCHAR(100) UNIQUE NOT NULL,
        stock INTEGER NOT NULL DEFAULT 0,
        version BIGINT NOT NULL DEFAULT 1,
        reserved_stock INTEGER NOT NULL DEFAULT 0,
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        CHECK (stock >= 0),
        CHECK (reserved_stock >= 0),
        CHECK (stock >= reserved_stock)
    );
    
    CREATE INDEX IF NOT EXISTS idx_products_sku ON products(sku);
    
    -- Orders table to track reservations
    CREATE TABLE IF NOT EXISTS orders (
        id SERIAL PRIMARY KEY,
        order_number VARCHAR(50) UNIQUE NOT NULL,
        product_id INTEGER REFERENCES products(id),
        quantity INTEGER NOT NULL,
        status VARCHAR(20) NOT NULL DEFAULT 'pending',
        created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
        CHECK (quantity > 0)
    );
    `
    _, err := sm.db.ExecContext(ctx, query)
    return err
}

// GetProduct retrieves a product with its current version
func (sm *StockManager) GetProduct(ctx context.Context, productID int64) (*Product, error) {
    query := `
        SELECT id, name, sku, stock, version, created_at, updated_at
        FROM products
        WHERE id = $1
    `
    
    var p Product
    err := sm.db.QueryRowContext(ctx, query, productID).Scan(
        &p.ID, &p.Name, &p.SKU, &p.Stock, &p.Version, &p.CreatedAt, &p.UpdatedAt,
    )
    
    if err == sql.ErrNoRows {
        return nil, ErrProductNotFound
    }
    if err != nil {
        return nil, fmt.Errorf("failed to get product: %w", err)
    }
    
    return &p, nil
}

// ReserveStock attempts to reserve stock using optimistic locking
// This is the KEY method that prevents over-selling
func (sm *StockManager) ReserveStock(ctx context.Context, productID int64, quantity int, maxRetries int) (*Product, error) {
    if quantity <= 0 {
        return nil, ErrInvalidQuantity
    }
    
    var lastErr error
    
    for attempt := 0; attempt <= maxRetries; attempt++ {
        if attempt > 0 {
            // Exponential backoff with jitter
            backoff := time.Duration(attempt*attempt*10) * time.Millisecond
            time.Sleep(backoff)
            log.Printf("Retry attempt %d for product %d", attempt, productID)
        }
        
        // STEP 1: Read current product state with version
        product, err := sm.GetProduct(ctx, productID)
        if err != nil {
            return nil, err
        }
        
        // STEP 2: Validate business rules (prevent over-selling)
        if product.Stock < quantity {
            return nil, fmt.Errorf("%w: requested %d, available %d", 
                ErrInsufficientStock, quantity, product.Stock)
        }
        
        // STEP 3: Calculate new stock
        newStock := product.Stock - quantity
        currentVersion := product.Version
        
        // STEP 4: Update with optimistic lock (version check)
        // This is atomic - either succeeds completely or fails
        query := `
            UPDATE products
            SET stock = $1,
                version = version + 1,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = $2 AND version = $3
            RETURNING id, name, sku, stock, version, created_at, updated_at
        `
        
        var updated Product
        err = sm.db.QueryRowContext(ctx, query, newStock, productID, currentVersion).Scan(
            &updated.ID, &updated.Name, &updated.SKU, &updated.Stock, 
            &updated.Version, &updated.CreatedAt, &updated.UpdatedAt,
        )
        
        if err == sql.ErrNoRows {
            // Version mismatch - someone else modified the record
            lastErr = ErrVersionMismatch
            log.Printf("Version mismatch for product %d (expected version %d)", 
                productID, currentVersion)
            continue // Retry
        }
        
        if err != nil {
            return nil, fmt.Errorf("failed to update stock: %w", err)
        }
        
        // Success!
        log.Printf("✓ Successfully reserved %d units of product %d (attempt %d, version %d→%d)", 
            quantity, productID, attempt+1, currentVersion, updated.Version)
        return &updated, nil
    }
    
    // All retries exhausted
    return nil, fmt.Errorf("failed after %d retries: %w", maxRetries, lastErr)
}

// ReserveStockWithOrder reserves stock and creates an order in a transaction
func (sm *StockManager) ReserveStockWithOrder(ctx context.Context, orderNumber string, productID int64, quantity int, maxRetries int) (*Product, error) {
    if quantity <= 0 {
        return nil, ErrInvalidQuantity
    }
    
    var lastErr error
    
    for attempt := 0; attempt <= maxRetries; attempt++ {
        if attempt > 0 {
            backoff := time.Duration(attempt*attempt*10) * time.Millisecond
            time.Sleep(backoff)
        }
        
        // Start transaction
        tx, err := sm.db.BeginTx(ctx, nil)
        if err != nil {
            return nil, fmt.Errorf("failed to begin transaction: %w", err)
        }
        
        // Read and lock
        product, err := sm.getProductTx(ctx, tx, productID)
        if err != nil {
            tx.Rollback()
            return nil, err
        }
        
        // Check stock
        if product.Stock < quantity {
            tx.Rollback()
            return nil, fmt.Errorf("%w: requested %d, available %d", 
                ErrInsufficientStock, quantity, product.Stock)
        }
        
        // Update stock with version check
        updateQuery := `
            UPDATE products
            SET stock = stock - $1,
                version = version + 1,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = $2 AND version = $3
            RETURNING id, name, sku, stock, version, created_at, updated_at
        `
        
        var updated Product
        err = tx.QueryRowContext(ctx, updateQuery, quantity, productID, product.Version).Scan(
            &updated.ID, &updated.Name, &updated.SKU, &updated.Stock,
            &updated.Version, &updated.CreatedAt, &updated.UpdatedAt,
        )
        
        if err == sql.ErrNoRows {
            tx.Rollback()
            lastErr = ErrVersionMismatch
            continue
        }
        
        if err != nil {
            tx.Rollback()
            return nil, fmt.Errorf("failed to update stock: %w", err)
        }
        
        // Create order record
        orderQuery := `
            INSERT INTO orders (order_number, product_id, quantity, status)
            VALUES ($1, $2, $3, 'confirmed')
        `
        _, err = tx.ExecContext(ctx, orderQuery, orderNumber, productID, quantity)
        if err != nil {
            tx.Rollback()
            return nil, fmt.Errorf("failed to create order: %w", err)
        }
        
        // Commit transaction
        if err := tx.Commit(); err != nil {
            return nil, fmt.Errorf("failed to commit transaction: %w", err)
        }
        
        log.Printf("✓ Order %s: reserved %d units of product %d", 
            orderNumber, quantity, productID)
        return &updated, nil
    }
    
    return nil, fmt.Errorf("failed after %d retries: %w", maxRetries, lastErr)
}

func (sm *StockManager) getProductTx(ctx context.Context, tx *sql.Tx, productID int64) (*Product, error) {
    query := `
        SELECT id, name, sku, stock, version, created_at, updated_at
        FROM products
        WHERE id = $1
    `
    
    var p Product
    err := tx.QueryRowContext(ctx, query, productID).Scan(
        &p.ID, &p.Name, &p.SKU, &p.Stock, &p.Version, &p.CreatedAt, &p.UpdatedAt,
    )
    
    if err == sql.ErrNoRows {
        return nil, ErrProductNotFound
    }
    return &p, err
}

// CreateProduct adds a new product
func (sm *StockManager) CreateProduct(ctx context.Context, name, sku string, initialStock int) (*Product, error) {
    query := `
        INSERT INTO products (name, sku, stock, version)
        VALUES ($1, $2, $3, 1)
        RETURNING id, name, sku, stock, version, created_at, updated_at
    `
    
    var p Product
    err := sm.db.QueryRowContext(ctx, query, name, sku, initialStock).Scan(
        &p.ID, &p.Name, &p.SKU, &p.Stock, &p.Version, &p.CreatedAt, &p.UpdatedAt,
    )
    
    if err != nil {
        return nil, fmt.Errorf("failed to create product: %w", err)
    }
    
    return &p, nil
}

// RestockProduct adds stock back
func (sm *StockManager) RestockProduct(ctx context.Context, productID int64, quantity int) (*Product, error) {
    if quantity <= 0 {
        return nil, ErrInvalidQuantity
    }
    
    query := `
        UPDATE products
        SET stock = stock + $1,
            version = version + 1,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = $2
        RETURNING id, name, sku, stock, version, created_at, updated_at
    `
    
    var p Product
    err := sm.db.QueryRowContext(ctx, query, quantity, productID).Scan(
        &p.ID, &p.Name, &p.SKU, &p.Stock, &p.Version, &p.CreatedAt, &p.UpdatedAt,
    )
    
    if err == sql.ErrNoRows {
        return nil, ErrProductNotFound
    }
    
    if err != nil {
        return nil, fmt.Errorf("failed to restock: %w", err)
    }
    
    return &p, nil
}
```

### main.go
```go
package main

import (
    "context"
    "database/sql"
    "fmt"
    "log"
    "sync"
    "time"

    _ "github.com/lib/pq"
)

func main() {
    // Database connection
    connStr := "host=localhost port=5432 user=postgres password=postgres dbname=ecommerce sslmode=disable"
    
    db, err := sql.Open("postgres", connStr)
    if err != nil {
        log.Fatal(err)
    }
    defer db.Close()
    
    // Configure connection pool
    db.SetMaxOpenConns(25)
    db.SetMaxIdleConns(10)
    db.SetConnMaxLifetime(5 * time.Minute)
    
    // Test connection
    if err := db.Ping(); err != nil {
        log.Fatal("Cannot connect to database:", err)
    }
    
    ctx := context.Background()
    sm := NewStockManager(db)
    
    // Initialize database
    if err := sm.InitDB(ctx); err != nil {
        log.Fatal("Failed to initialize database:", err)
    }
    
    fmt.Println("=== Preventing Over-Selling Demo ===\n")
    
    // Create test product with LIMITED stock
    product, err := sm.CreateProduct(ctx, "PlayStation 5", "PS5-CONSOLE", 5)
    if err != nil {
        log.Fatal("Failed to create product:", err)
    }
    
    fmt.Printf("Created product: %s\n", product.Name)
    fmt.Printf("  Stock: %d units\n", product.Stock)
    fmt.Printf("  Version: %d\n\n", product.Version)
    
    // Simulate BLACK FRIDAY scenario: 10 customers trying to buy 1 unit each
    // But we only have 5 units in stock!
    fmt.Println("--- Simulating 10 concurrent customers (only 5 units available) ---\n")
    
    var wg sync.WaitGroup
    results := make(chan ReservationResult, 10)
    
    startTime := time.Now()
    
    for i := 0; i < 10; i++ {
        wg.Add(1)
        go func(customerID int) {
            defer wg.Done()
            
            orderNum := fmt.Sprintf("ORDER-%d", customerID)
            reserved, err := sm.ReserveStockWithOrder(ctx, orderNum, product.ID, 1, 5)
            
            result := ReservationResult{
                Success:  err == nil,
                Product:  reserved,
                Attempts: 1,
            }
            
            if err != nil {
                result.Error = err.Error()
            }
            
            results <- result
        }(i)
    }
    
    wg.Wait()
    close(results)
    
    duration := time.Since(startTime)
    
    // Analyze results
    successCount := 0
    failedDueToStock := 0
    versionConflicts := 0
    
    fmt.Println("\n--- Results ---")
    for result := range results {
        if result.Success {
            successCount++
            fmt.Printf("✓ Order successful - Remaining stock: %d (Version: %d)\n", 
                result.Product.Stock, result.Product.Version)
        } else {
            if result.Error == ErrInsufficientStock.Error() || 
               contains(result.Error, "insufficient stock") {
                failedDueToStock++
                fmt.Printf("✗ Order failed - Out of stock\n")
            } else {
                versionConflicts++
                fmt.Printf("✗ Order failed - %s\n", result.Error)
            }
        }
    }
    
    fmt.Printf("\n--- Summary ---\n")
    fmt.Printf("Total customers: 10\n")
    fmt.Printf("Available stock: 5\n")
    fmt.Printf("Successful orders: %d ✓\n", successCount)
    fmt.Printf("Failed (out of stock): %d\n", failedDueToStock)
    fmt.Printf("Failed (version conflicts): %d\n", versionConflicts)
    fmt.Printf("Duration: %v\n", duration)
    
    // Verify final state
    finalProduct, err := sm.GetProduct(ctx, product.ID)
    if err != nil {
        log.Fatal("Failed to get final state:", err)
    }
    
    fmt.Printf("\n--- Final Product State ---\n")
    fmt.Printf("Stock: %d (Expected: 0)\n", finalProduct.Stock)
    fmt.Printf("Version: %d\n", finalProduct.Version)
    
    // Verify no over-selling occurred
    if successCount == 5 && finalProduct.Stock == 0 {
        fmt.Println("\n🎉 SUCCESS: Over-selling prevented! Exactly 5 orders succeeded.")
    } else {
        fmt.Printf("\n⚠️  WARNING: Expected 5 successful orders with 0 remaining stock\n")
    }
}

func contains(s, substr string) bool {
    return len(s) >= len(substr) && (s == substr || len(s) > len(substr) && 
        (s[:len(substr)] == substr || s[len(s)-len(substr):] == substr || 
         findSubstring(s, substr)))
}

func findSubstring(s, substr string) bool {
    for i := 0; i <= len(s)-len(substr); i++ {
        if s[i:i+len(substr)] == substr {
            return true
        }
    }
    return false
}
```

---

## Testing Concurrent Scenarios

### Test Case 1: Normal Load (5 customers, 10 items)
```go
// Expected: All 5 succeed
product := createProduct("Item", "SKU-001", 10)
simulateConcurrentPurchases(5, 1, product.ID)
```

### Test Case 2: High Contention (20 customers, 5 items)
```go
// Expected: Exactly 5 succeed, 15 get "out of stock"
product := createProduct("Hot Item", "SKU-002", 5)
simulateConcurrentPurchases(20, 1, product.ID)
```

### Test Case 3: Bulk Orders (10 customers buying 2 each, 10 items)
```go
// Expected: Exactly 5 succeed (5 × 2 = 10 units)
product := createProduct("Bulk Item", "SKU-003", 10)
simulateConcurrentPurchases(10, 2, product.ID)
```

### Running Tests
```bash
# Setup
createdb ecommerce
go mod init prevent-overselling
go get github.com/lib/pq

# Run
go run .

# Expected output:
# ✓ 5 successful orders
# ✗ 5 failed (insufficient stock)
# Final stock: 0
# 🎉 No over-selling!
```

---

## Best Practices

### 1. Always Use Database Constraints
```sql
-- Prevent negative stock (last line of defense)
ALTER TABLE products ADD CONSTRAINT check_stock_positive 
CHECK (stock >= 0);

-- Prevent reserved stock exceeding actual stock
ALTER TABLE products ADD CONSTRAINT check_reserved_valid
CHECK (stock >= reserved_stock);
```

### 2. Implement Proper Retry Logic
```go
// Exponential backoff with jitter
func calculateBackoff(attempt int) time.Duration {
    base := time.Duration(attempt * attempt * 10) * time.Millisecond
    jitter := time.Duration(rand.Intn(10)) * time.Millisecond
    return base + jitter
}
```

### 3. Use Transactions for Multi-Step Operations
```go
// Reserve stock + Create order = Atomic transaction
tx, _ := db.Begin()
reserveStock(tx, productID, quantity)
createOrder(tx, orderData)
tx.Commit()
```

### 4. Monitor Version Conflict Rate
```go
// If conflict rate > 20%, consider:
// - Increasing retry limit
// - Caching product info
// - Using pessimistic locking for hot items
```

### 5. Handle Errors Gracefully
```go
switch {
case errors.Is(err, ErrInsufficientStock):
    return "Sorry, this item is out of stock"
case errors.Is(err, ErrVersionMismatch):
    return "Please try again (high demand)"
default:
    return "An error occurred, please try again"
}
```

---

## Performance Considerations

### When Optimistic Locking Works Well ✓
- Moderate concurrency (< 50 concurrent users per item)
- Normal inventory levels (> 10 units)
- Distributed customers (different time zones)

### When It Struggles ❌
- Flash sales (1000+ concurrent users)
- Very limited stock (1-2 units)
- Popular items (PS5, concert tickets)

### Solutions for High Contention

#### Option 1: Queue System
```go
// Use Redis or RabbitMQ to queue purchase requests
// Process sequentially
queue.Enqueue(purchaseRequest)
```

#### Option 2: Pre-Allocation
```go
// Reserve stock in batches for web servers
// Each server has its own mini-inventory
server1Stock := allocate(productID, 100)
server2Stock := allocate(productID, 100)
```

#### Option 3: Hybrid Locking
```go
// Use pessimistic locking for hot items
if product.IsTrending {
    return pessimisticReserve(productID)
}
return optimisticReserve(productID)
```

---

## Monitoring and Alerts

```go
// Track key metrics
type Metrics struct {
    TotalAttempts      int64
    SuccessfulReserves int64
    VersionConflicts   int64
    StockoutErrors     int64
    AvgRetries         float64
}

// Alert if version conflict rate > threshold
if conflictRate > 0.20 {
    alert("High contention on product %d", productID)
}
```

---

## References

- [[PostgreSQL Concurrency Control](https://www.postgresql.org/docs/current/mvcc.html)](https://www.postgresql.org/docs/current/mvcc.html)
- [[Optimistic vs Pessimistic Locking](https://stackoverflow.com/questions/129329/optimistic-vs-pessimistic-locking)](https://stackoverflow.com/questions/129329/optimistic-vs-pessimistic-locking)
- [[Go database/sql Best Practices](https://go.dev/doc/database/sql)](https://go.dev/doc/database/sql)

---

## License
MIT

## Contributing
Pull requests welcome! Please ensure all tests pass and add new tests for new features.