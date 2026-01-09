# Preventing Double Booking in Ticket Reservation Systems

## Table of Contents
- [[Overview](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#overview)](#overview)
- [[The Problem](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#the-problem)](#the-problem)
- [[Solution Approaches](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#solution-approaches)](#solution-approaches)
- [[Implementation with Optimistic Locking](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#implementation-with-optimistic-locking)](#implementation-with-optimistic-locking)
- [[Complete Go + PostgreSQL Example](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#complete-go--postgresql-example)](#complete-go--postgresql-example)
- [[Testing Concurrent Scenarios](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#testing-concurrent-scenarios)](#testing-concurrent-scenarios)
- [[Seat Selection vs First-Come-First-Serve](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#seat-selection-vs-first-come-first-serve)](#seat-selection-vs-first-come-first-serve)
- [[Best Practices](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#best-practices)](#best-practices)
- [[Performance Considerations](https://claude.ai/chat/a66f96b8-c492-4134-90ff-27035fa7dfa0#performance-considerations)](#performance-considerations)

---

![alt](url)
<img width="1536" height="1024" alt="Optimistic Locking" src="https://github.com/user-attachments/assets/e6ba2c9a-aab1-4a4d-9d26-79a2e187575e" />


## Overview

Double booking occurs when a ticket booking system allows multiple customers to reserve the same seat/ticket simultaneously. This is critical in scenarios like:

- **Concert/Event tickets** - Specific seat numbers
- **Movie theaters** - Row and seat selection
- **Train/Flight bookings** - Seat assignments
- **Conference registrations** - Limited capacity

**Example Scenario:**
- Event has 1 seat remaining (Seat A10)
- Customer A and Customer B both see "A10 Available"
- Both click "Reserve" at the same time
- Without proper concurrency control, both reservations may succeed → double booking!

---

## The Problem

### Race Condition Illustration

```
Time    Customer A              Database (Seat A10)        Customer B
----    ----------              -------------------        ----------
T1      View seat A10           Status: available          
T2                              Status: available          View seat A10
T3      Check: available ✓      Status: available
T4                              Status: available          Check: available ✓
T5      Reserve A10             Status: reserved (A)       
T6                              Status: reserved (B) ❌    Reserve A10
```

**Result:** Both customers think they have seat A10! 🎫🎫 → Disaster at venue entrance.

### Real-World Impact
- **Customer dissatisfaction** - Angry customers with same seat
- **Revenue loss** - Refunds and compensation
- **Brand damage** - Loss of trust
- **Operational chaos** - Staff handling conflicts at venue

---

## Solution Approaches

### 1. Pessimistic Locking (SELECT FOR UPDATE)
Lock the seat row during the entire transaction.

```sql
BEGIN;
SELECT * FROM seats WHERE id = 'A10' FOR UPDATE;
-- Seat is locked, no one else can read/modify it
UPDATE seats SET status = 'reserved' WHERE id = 'A10';
COMMIT;
```

**Pros:** 
- Guaranteed no double booking
- Simple to implement

**Cons:**
- Holds locks during user think time
- Can cause deadlocks
- Poor user experience (blocking)

### 2. Optimistic Locking with Version ⭐ (Recommended)
Use version number to detect concurrent modifications.

**Pros:**
- Better performance
- No locks during selection
- Scales well

**Cons:**
- Requires retry logic
- Poor under extreme contention

### 3. Reservation Timeout Pattern
Temporarily hold seats with expiration.

```
1. User selects seat → Status: "pending" (expires in 10 min)
2. User completes payment → Status: "confirmed"
3. Timeout expires → Status: "available" again
```

### 4. Two-Phase Commit
Separate selection and confirmation phases.

---

## Implementation with Optimistic Locking

### Database Schema

```sql
-- Events table
CREATE TABLE events (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    event_date TIMESTAMP NOT NULL,
    venue VARCHAR(255) NOT NULL,
    total_seats INTEGER NOT NULL,
    available_seats INTEGER NOT NULL,
    version BIGINT NOT NULL DEFAULT 1,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CHECK (available_seats >= 0),
    CHECK (available_seats <= total_seats)
);

-- Seats table
CREATE TABLE seats (
    id SERIAL PRIMARY KEY,
    event_id INTEGER REFERENCES events(id),
    seat_number VARCHAR(10) NOT NULL,
    row_number VARCHAR(5) NOT NULL,
    section VARCHAR(50),
    price DECIMAL(10,2) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'available',
    version BIGINT NOT NULL DEFAULT 1,
    reserved_at TIMESTAMP,
    reserved_until TIMESTAMP,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(event_id, seat_number),
    CHECK (status IN ('available', 'reserved', 'confirmed', 'locked'))
);

-- Bookings table
CREATE TABLE bookings (
    id SERIAL PRIMARY KEY,
    booking_number VARCHAR(50) UNIQUE NOT NULL,
    event_id INTEGER REFERENCES events(id),
    customer_email VARCHAR(255) NOT NULL,
    customer_name VARCHAR(255) NOT NULL,
    total_amount DECIMAL(10,2) NOT NULL,
    status VARCHAR(20) NOT NULL DEFAULT 'pending',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    expires_at TIMESTAMP,
    confirmed_at TIMESTAMP,
    CHECK (status IN ('pending', 'confirmed', 'cancelled', 'expired'))
);

-- Booking seats (junction table)
CREATE TABLE booking_seats (
    id SERIAL PRIMARY KEY,
    booking_id INTEGER REFERENCES bookings(id),
    seat_id INTEGER REFERENCES seats(id),
    price DECIMAL(10,2) NOT NULL,
    UNIQUE(booking_id, seat_id)
);

-- Indexes for performance
CREATE INDEX idx_seats_event_status ON seats(event_id, status);
CREATE INDEX idx_seats_reserved_until ON seats(reserved_until) WHERE status = 'reserved';
CREATE INDEX idx_bookings_expires_at ON bookings(expires_at) WHERE status = 'pending';
```

### How Optimistic Locking Works for Tickets

```
1. User views available seats
   SELECT * FROM seats WHERE event_id = 1 AND status = 'available';

2. User selects seat A10 (version = 5)
   
3. System attempts to reserve with version check
   UPDATE seats 
   SET status = 'reserved',
       version = version + 1,
       reserved_at = NOW(),
       reserved_until = NOW() + INTERVAL '10 minutes'
   WHERE id = 'A10' AND version = 5 AND status = 'available';

4. Check affected rows
   - If 1 row affected → Success! ✓
   - If 0 rows affected → Someone else got it first (show alternative seats) ❌
```

### Concurrent Booking Example

```
Time    Customer A                  Database (Seat A10)        Customer B
----    ----------                  -------------------        ----------
T1      View seats                  status=available, v=10     
T2                                  status=available, v=10     View seats
T3      Select A10                  status=available, v=10     
T4                                  status=available, v=10     Select A10
T5      Reserve (ver=10)            status=reserved, v=11 ✓    
T6                                  status=reserved, v=11      Reserve (ver=10) ❌
T7      Show payment page           status=reserved, v=11      
T8                                  status=reserved, v=11      Error: Seat taken!
T9                                  status=reserved, v=11      Show alternatives
```

**Result:** Only Customer A gets seat A10. Customer B sees "This seat was just taken" + alternative seats. ✓

---

## Complete Go + PostgreSQL Example

### Project Structure
```
ticket-booking/
├── main.go
├── models.go
├── booking_manager.go
├── seat_manager.go
├── cleanup.go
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
    ErrSeatNotAvailable    = errors.New("seat is not available")
    ErrSeatNotFound        = errors.New("seat not found")
    ErrEventNotFound       = errors.New("event not found")
    ErrBookingNotFound     = errors.New("booking not found")
    ErrVersionMismatch     = errors.New("version mismatch: seat was reserved by another customer")
    ErrBookingExpired      = errors.New("booking has expired")
    ErrInvalidQuantity     = errors.New("quantity must be positive")
)

type Event struct {
    ID             int64     `json:"id"`
    Name           string    `json:"name"`
    EventDate      time.Time `json:"event_date"`
    Venue          string    `json:"venue"`
    TotalSeats     int       `json:"total_seats"`
    AvailableSeats int       `json:"available_seats"`
    Version        int64     `json:"version"`
    CreatedAt      time.Time `json:"created_at"`
}

type Seat struct {
    ID            int64     `json:"id"`
    EventID       int64     `json:"event_id"`
    SeatNumber    string    `json:"seat_number"`
    RowNumber     string    `json:"row_number"`
    Section       string    `json:"section"`
    Price         float64   `json:"price"`
    Status        string    `json:"status"` // available, reserved, confirmed, locked
    Version       int64     `json:"version"`
    ReservedAt    *time.Time `json:"reserved_at,omitempty"`
    ReservedUntil *time.Time `json:"reserved_until,omitempty"`
    CreatedAt     time.Time `json:"created_at"`
}

type Booking struct {
    ID            int64     `json:"id"`
    BookingNumber string    `json:"booking_number"`
    EventID       int64     `json:"event_id"`
    CustomerEmail string    `json:"customer_email"`
    CustomerName  string    `json:"customer_name"`
    TotalAmount   float64   `json:"total_amount"`
    Status        string    `json:"status"` // pending, confirmed, cancelled, expired
    CreatedAt     time.Time `json:"created_at"`
    ExpiresAt     *time.Time `json:"expires_at,omitempty"`
    ConfirmedAt   *time.Time `json:"confirmed_at,omitempty"`
    Seats         []Seat    `json:"seats,omitempty"`
}

type ReservationRequest struct {
    EventID       int64    `json:"event_id"`
    SeatIDs       []int64  `json:"seat_ids"`
    CustomerEmail string   `json:"customer_email"`
    CustomerName  string   `json:"customer_name"`
}
```

### seat_manager.go
```go
package main

import (
    "context"
    "database/sql"
    "fmt"
    "log"
    "time"
)

type SeatManager struct {
    db *sql.DB
}

func NewSeatManager(db *sql.DB) *SeatManager {
    return &SeatManager{db: db}
}

// GetAvailableSeats returns all available seats for an event
func (sm *SeatManager) GetAvailableSeats(ctx context.Context, eventID int64) ([]Seat, error) {
    query := `
        SELECT id, event_id, seat_number, row_number, section, price, 
               status, version, created_at
        FROM seats
        WHERE event_id = $1 AND status = 'available'
        ORDER BY row_number, seat_number
    `
    
    rows, err := sm.db.QueryContext(ctx, query, eventID)
    if err != nil {
        return nil, fmt.Errorf("failed to get available seats: %w", err)
    }
    defer rows.Close()
    
    var seats []Seat
    for rows.Next() {
        var s Seat
        err := rows.Scan(&s.ID, &s.EventID, &s.SeatNumber, &s.RowNumber,
            &s.Section, &s.Price, &s.Status, &s.Version, &s.CreatedAt)
        if err != nil {
            return nil, err
        }
        seats = append(seats, s)
    }
    
    return seats, nil
}

// GetSeat retrieves a specific seat with its current version
func (sm *SeatManager) GetSeat(ctx context.Context, seatID int64) (*Seat, error) {
    query := `
        SELECT id, event_id, seat_number, row_number, section, price,
               status, version, reserved_at, reserved_until, created_at
        FROM seats
        WHERE id = $1
    `
    
    var s Seat
    err := sm.db.QueryRowContext(ctx, query, seatID).Scan(
        &s.ID, &s.EventID, &s.SeatNumber, &s.RowNumber, &s.Section,
        &s.Price, &s.Status, &s.Version, &s.ReservedAt, &s.ReservedUntil,
        &s.CreatedAt,
    )
    
    if err == sql.ErrNoRows {
        return nil, ErrSeatNotFound
    }
    if err != nil {
        return nil, fmt.Errorf("failed to get seat: %w", err)
    }
    
    return &s, nil
}

// ReserveSeat attempts to reserve a seat using optimistic locking
// Returns the updated seat or an error
func (sm *SeatManager) ReserveSeat(ctx context.Context, seatID int64, reservationMinutes int) (*Seat, error) {
    // Read current seat state
    seat, err := sm.GetSeat(ctx, seatID)
    if err != nil {
        return nil, err
    }
    
    // Validate seat is available
    if seat.Status != "available" {
        return nil, fmt.Errorf("%w: current status is %s", ErrSeatNotAvailable, seat.Status)
    }
    
    currentVersion := seat.Version
    reservedUntil := time.Now().Add(time.Duration(reservationMinutes) * time.Minute)
    
    // Update with optimistic lock (version check)
    query := `
        UPDATE seats
        SET status = 'reserved',
            version = version + 1,
            reserved_at = NOW(),
            reserved_until = $1
        WHERE id = $2 AND version = $3 AND status = 'available'
        RETURNING id, event_id, seat_number, row_number, section, price,
                  status, version, reserved_at, reserved_until, created_at
    `
    
    var updated Seat
    err = sm.db.QueryRowContext(ctx, query, reservedUntil, seatID, currentVersion).Scan(
        &updated.ID, &updated.EventID, &updated.SeatNumber, &updated.RowNumber,
        &updated.Section, &updated.Price, &updated.Status, &updated.Version,
        &updated.ReservedAt, &updated.ReservedUntil, &updated.CreatedAt,
    )
    
    if err == sql.ErrNoRows {
        // Version mismatch or status changed
        return nil, ErrVersionMismatch
    }
    
    if err != nil {
        return nil, fmt.Errorf("failed to reserve seat: %w", err)
    }
    
    log.Printf("✓ Reserved seat %s (ID: %d, version %d→%d)",
        updated.SeatNumber, updated.ID, currentVersion, updated.Version)
    
    return &updated, nil
}

// ConfirmSeat marks a reserved seat as confirmed (after payment)
func (sm *SeatManager) ConfirmSeat(ctx context.Context, seatID int64) error {
    query := `
        UPDATE seats
        SET status = 'confirmed',
            version = version + 1
        WHERE id = $1 AND status = 'reserved'
    `
    
    result, err := sm.db.ExecContext(ctx, query, seatID)
    if err != nil {
        return fmt.Errorf("failed to confirm seat: %w", err)
    }
    
    rows, _ := result.RowsAffected()
    if rows == 0 {
        return ErrSeatNotFound
    }
    
    return nil
}

// ReleaseSeat makes a seat available again (cancellation or timeout)
func (sm *SeatManager) ReleaseSeat(ctx context.Context, seatID int64) error {
    query := `
        UPDATE seats
        SET status = 'available',
            version = version + 1,
            reserved_at = NULL,
            reserved_until = NULL
        WHERE id = $1 AND status IN ('reserved', 'locked')
    `
    
    result, err := sm.db.ExecContext(ctx, query, seatID)
    if err != nil {
        return fmt.Errorf("failed to release seat: %w", err)
    }
    
    rows, _ := result.RowsAffected()
    if rows == 0 {
        return ErrSeatNotFound
    }
    
    log.Printf("Released seat ID %d back to available", seatID)
    return nil
}
```

### booking_manager.go
```go
package main

import (
    "context"
    "database/sql"
    "fmt"
    "log"
    "time"
    
    "github.com/google/uuid"
)

type BookingManager struct {
    db          *sql.DB
    seatManager *SeatManager
}

func NewBookingManager(db *sql.DB, sm *SeatManager) *BookingManager {
    return &BookingManager{
        db:          db,
        seatManager: sm,
    }
}

// CreateBooking creates a booking with seat reservations atomically
func (bm *BookingManager) CreateBooking(ctx context.Context, req ReservationRequest, reservationMinutes int) (*Booking, error) {
    if len(req.SeatIDs) == 0 {
        return nil, ErrInvalidQuantity
    }
    
    // Start transaction
    tx, err := bm.db.BeginTx(ctx, nil)
    if err != nil {
        return nil, fmt.Errorf("failed to begin transaction: %w", err)
    }
    defer tx.Rollback()
    
    // Generate booking number
    bookingNumber := fmt.Sprintf("BK-%s", uuid.New().String()[:8])
    expiresAt := time.Now().Add(time.Duration(reservationMinutes) * time.Minute)
    
    var totalAmount float64
    var reservedSeats []Seat
    
    // Reserve each seat with optimistic locking
    for _, seatID := range req.SeatIDs {
        // Get seat info
        seat, err := bm.getSeatTx(ctx, tx, seatID)
        if err != nil {
            return nil, err
        }
        
        // Check if available
        if seat.Status != "available" {
            return nil, fmt.Errorf("%w: seat %s is %s", 
                ErrSeatNotAvailable, seat.SeatNumber, seat.Status)
        }
        
        currentVersion := seat.Version
        
        // Reserve with version check
        updateQuery := `
            UPDATE seats
            SET status = 'reserved',
                version = version + 1,
                reserved_at = NOW(),
                reserved_until = $1
            WHERE id = $2 AND version = $3 AND status = 'available'
        `
        
        result, err := tx.ExecContext(ctx, updateQuery, expiresAt, seatID, currentVersion)
        if err != nil {
            return nil, fmt.Errorf("failed to reserve seat %d: %w", seatID, err)
        }
        
        rows, _ := result.RowsAffected()
        if rows == 0 {
            return nil, fmt.Errorf("%w: seat %s was just reserved by another customer", 
                ErrVersionMismatch, seat.SeatNumber)
        }
        
        seat.Status = "reserved"
        seat.Version++
        reservedSeats = append(reservedSeats, *seat)
        totalAmount += seat.Price
    }
    
    // Create booking record
    bookingQuery := `
        INSERT INTO bookings (booking_number, event_id, customer_email, customer_name, 
                             total_amount, status, expires_at)
        VALUES ($1, $2, $3, $4, $5, 'pending', $6)
        RETURNING id, booking_number, event_id, customer_email, customer_name,
                  total_amount, status, created_at, expires_at
    `
    
    var booking Booking
    err = tx.QueryRowContext(ctx, bookingQuery,
        bookingNumber, req.EventID, req.CustomerEmail, req.CustomerName,
        totalAmount, expiresAt,
    ).Scan(
        &booking.ID, &booking.BookingNumber, &booking.EventID,
        &booking.CustomerEmail, &booking.CustomerName, &booking.TotalAmount,
        &booking.Status, &booking.CreatedAt, &booking.ExpiresAt,
    )
    
    if err != nil {
        return nil, fmt.Errorf("failed to create booking: %w", err)
    }
    
    // Link seats to booking
    for _, seat := range reservedSeats {
        _, err := tx.ExecContext(ctx,
            "INSERT INTO booking_seats (booking_id, seat_id, price) VALUES ($1, $2, $3)",
            booking.ID, seat.ID, seat.Price,
        )
        if err != nil {
            return nil, fmt.Errorf("failed to link seat to booking: %w", err)
        }
    }
    
    // Commit transaction
    if err := tx.Commit(); err != nil {
        return nil, fmt.Errorf("failed to commit transaction: %w", err)
    }
    
    booking.Seats = reservedSeats
    
    log.Printf("✓ Created booking %s for %s (%d seats, $%.2f)",
        booking.BookingNumber, booking.CustomerName, len(reservedSeats), totalAmount)
    
    return &booking, nil
}

// ConfirmBooking confirms payment and locks seats permanently
func (bm *BookingManager) ConfirmBooking(ctx context.Context, bookingNumber string) (*Booking, error) {
    tx, err := bm.db.BeginTx(ctx, nil)
    if err != nil {
        return nil, fmt.Errorf("failed to begin transaction: %w", err)
    }
    defer tx.Rollback()
    
    // Get booking
    var booking Booking
    err = tx.QueryRowContext(ctx, `
        SELECT id, booking_number, event_id, customer_email, customer_name,
               total_amount, status, created_at, expires_at
        FROM bookings
        WHERE booking_number = $1
    `, bookingNumber).Scan(
        &booking.ID, &booking.BookingNumber, &booking.EventID,
        &booking.CustomerEmail, &booking.CustomerName, &booking.TotalAmount,
        &booking.Status, &booking.CreatedAt, &booking.ExpiresAt,
    )
    
    if err == sql.ErrNoRows {
        return nil, ErrBookingNotFound
    }
    if err != nil {
        return nil, err
    }
    
    // Check if expired
    if booking.ExpiresAt != nil && time.Now().After(*booking.ExpiresAt) {
        return nil, ErrBookingExpired
    }
    
    // Update booking status
    confirmedAt := time.Now()
    _, err = tx.ExecContext(ctx, `
        UPDATE bookings
        SET status = 'confirmed',
            confirmed_at = $1
        WHERE id = $2
    `, confirmedAt, booking.ID)
    
    if err != nil {
        return nil, fmt.Errorf("failed to confirm booking: %w", err)
    }
    
    // Confirm all seats
    _, err = tx.ExecContext(ctx, `
        UPDATE seats
        SET status = 'confirmed',
            version = version + 1
        WHERE id IN (
            SELECT seat_id FROM booking_seats WHERE booking_id = $1
        )
    `, booking.ID)
    
    if err != nil {
        return nil, fmt.Errorf("failed to confirm seats: %w", err)
    }
    
    if err := tx.Commit(); err != nil {
        return nil, fmt.Errorf("failed to commit: %w", err)
    }
    
    booking.Status = "confirmed"
    booking.ConfirmedAt = &confirmedAt
    
    log.Printf("✓ Confirmed booking %s", bookingNumber)
    return &booking, nil
}

// CancelBooking cancels a booking and releases seats
func (bm *BookingManager) CancelBooking(ctx context.Context, bookingNumber string) error {
    tx, err := bm.db.BeginTx(ctx, nil)
    if err != nil {
        return fmt.Errorf("failed to begin transaction: %w", err)
    }
    defer tx.Rollback()
    
    // Get booking
    var bookingID int64
    err = tx.QueryRowContext(ctx,
        "SELECT id FROM bookings WHERE booking_number = $1",
        bookingNumber,
    ).Scan(&bookingID)
    
    if err == sql.ErrNoRows {
        return ErrBookingNotFound
    }
    
    // Update booking
    _, err = tx.ExecContext(ctx,
        "UPDATE bookings SET status = 'cancelled' WHERE id = $1",
        bookingID,
    )
    if err != nil {
        return err
    }
    
    // Release seats
    _, err = tx.ExecContext(ctx, `
        UPDATE seats
        SET status = 'available',
            version = version + 1,
            reserved_at = NULL,
            reserved_until = NULL
        WHERE id IN (
            SELECT seat_id FROM booking_seats WHERE booking_id = $1
        )
    `, bookingID)
    
    if err != nil {
        return err
    }
    
    if err := tx.Commit(); err != nil {
        return err
    }
    
    log.Printf("Cancelled booking %s and released seats", bookingNumber)
    return nil
}

func (bm *BookingManager) getSeatTx(ctx context.Context, tx *sql.Tx, seatID int64) (*Seat, error) {
    query := `
        SELECT id, event_id, seat_number, row_number, section, price,
               status, version, created_at
        FROM seats
        WHERE id = $1
    `
    
    var s Seat
    err := tx.QueryRowContext(ctx, query, seatID).Scan(
        &s.ID, &s.EventID, &s.SeatNumber, &s.RowNumber, &s.Section,
        &s.Price, &s.Status, &s.Version, &s.CreatedAt,
    )
    
    if err == sql.ErrNoRows {
        return nil, ErrSeatNotFound
    }
    return &s, err
}

// GetBooking retrieves a booking with its seats
func (bm *BookingManager) GetBooking(ctx context.Context, bookingNumber string) (*Booking, error) {
    query := `
        SELECT b.id, b.booking_number, b.event_id, b.customer_email, b.customer_name,
               b.total_amount, b.status, b.created_at, b.expires_at, b.confirmed_at,
               s.id, s.seat_number, s.row_number, s.section, s.price, s.status
        FROM bookings b
        JOIN booking_seats bs ON b.id = bs.booking_id
        JOIN seats s ON bs.seat_id = s.id
        WHERE b.booking_number = $1
    `
    
    rows, err := bm.db.QueryContext(ctx, query, bookingNumber)
    if err != nil {
        return nil, err
    }
    defer rows.Close()
    
    var booking *Booking
    for rows.Next() {
        if booking == nil {
            booking = &Booking{}
            var seat Seat
            err := rows.Scan(
                &booking.ID, &booking.BookingNumber, &booking.EventID,
                &booking.CustomerEmail, &booking.CustomerName, &booking.TotalAmount,
                &booking.Status, &booking.CreatedAt, &booking.ExpiresAt, &booking.ConfirmedAt,
                &seat.ID, &seat.SeatNumber, &seat.RowNumber, &seat.Section,
                &seat.Price, &seat.Status,
            )
            if err != nil {
                return nil, err
            }
            booking.Seats = []Seat{seat}
        } else {
            var seat Seat
            err := rows.Scan(
                &booking.ID, &booking.BookingNumber, &booking.EventID,
                &booking.CustomerEmail, &booking.CustomerName, &booking.TotalAmount,
                &booking.Status, &booking.CreatedAt, &booking.ExpiresAt, &booking.ConfirmedAt,
                &seat.ID, &seat.SeatNumber, &seat.RowNumber, &seat.Section,
                &seat.Price, &seat.Status,
            )
            if err != nil {
                return nil, err
            }
            booking.Seats = append(booking.Seats, seat)
        }
    }
    
    if booking == nil {
        return nil, ErrBookingNotFound
    }
    
    return booking, nil
}
```

### cleanup.go
```go
package main

import (
    "context"
    "database/sql"
    "log"
    "time"
)

type CleanupService struct {
    db *sql.DB
}

func NewCleanupService(db *sql.DB) *CleanupService {
    return &CleanupService{db: db}
}

// ReleaseExpiredReservations releases seats from expired bookings
func (cs *CleanupService) ReleaseExpiredReservations(ctx context.Context) (int, error) {
    tx, err := cs.db.BeginTx(ctx, nil)
    if err != nil {
        return 0, err
    }
    defer tx.Rollback()
    
    // Find expired bookings
    var expiredBookingIDs []int64
    rows, err := tx.QueryContext(ctx, `
        SELECT id FROM bookings
        WHERE status = 'pending' AND expires_at < NOW()
    `)
    if err != nil {
        return 0, err
    }
    
    for rows.Next() {
        var id int64
        if err := rows.Scan(&id); err != nil {
            rows.Close()
            return 0, err
        }
        expiredBookingIDs = append(expiredBookingIDs, id)
    }
    rows.Close()
    
    if len(expiredBookingIDs) == 0 {
        return 0, nil
    }
    
    // Mark bookings as expired
    _, err = tx.ExecContext(ctx, `
        UPDATE bookings
        SET status = 'expired'
        WHERE id = ANY($1)
    `, expiredBookingIDs)
    if err != nil {
        return 0, err
    }
    
    // Release seats
    result, err := tx.ExecContext(ctx, `
        UPDATE seats
        SET status = 'available',
            version = version + 1,
            reserved_at = NULL,
            reserved_until = NULL
        WHERE status = 'reserved' AND reserved_until < NOW()
    `)
    if err != nil {
        return 0, err
    }
    
    if err := tx.Commit(); err != nil {
        return 0, err
    }
    
    released, _ := result.RowsAffected()
    log.Printf("Released %d expired seat reservations", released)
    
    return int(released), nil
}

// StartCleanupWor