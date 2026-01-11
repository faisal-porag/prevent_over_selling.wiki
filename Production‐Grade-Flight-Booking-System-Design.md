# Production-Grade Flight Booking System Design

## 1. System Overview

A flight booking system enables users to search, book, and manage flight reservations while handling complex operations like inventory management, payment processing, and real-time seat availability.

### Core Requirements
- Handle 10,000+ concurrent users
- 99.99% uptime SLA
- Sub-second search response times
- ACID compliance for bookings
- PCI DSS compliance for payments
- Real-time inventory synchronization

## 2. High-Level Architecture

### Microservices Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     API Gateway / Load Balancer              │
│                    (Kong / AWS ALB / NGINX)                  │
└────────────────────────┬────────────────────────────────────┘
                         │
        ┌────────────────┼────────────────┐
        │                │                │
┌───────▼───────┐ ┌─────▼──────┐ ┌──────▼────────┐
│  Search       │ │  Booking   │ │  User         │
│  Service      │ │  Service   │ │  Service      │
└───────────────┘ └────────────┘ └───────────────┘
        │                │                │
┌───────▼───────┐ ┌─────▼──────┐ ┌──────▼────────┐
│  Inventory    │ │  Payment   │ │  Notification │
│  Service      │ │  Service   │ │  Service      │
└───────────────┘ └────────────┘ └───────────────┘
        │                │                │
┌───────▼───────┐ ┌─────▼──────┐ ┌──────▼────────┐
│  Pricing      │ │  Analytics │ │  Partner      │
│  Service      │ │  Service   │ │  Integration  │
└───────────────┘ └────────────┘ └───────────────┘
```

## 3. Core Services Design

### 3.1 Search Service

**Responsibilities:**
- Flight search with filters (date, price, stops, airlines)
- Caching frequently searched routes
- Aggregating results from multiple sources

**Technology Stack:**
- Language: Go / Java (high performance)
- Cache: Redis Cluster (distributed caching)
- Search Engine: Elasticsearch (for complex queries)
- Message Queue: Kafka (for async updates)

**API Design:**
```json
POST /api/v1/flights/search
{
  "origin": "JFK",
  "destination": "LAX",
  "departureDate": "2026-02-15",
  "returnDate": "2026-02-22",
  "passengers": {
    "adults": 2,
    "children": 1,
    "infants": 0
  },
  "class": "economy",
  "filters": {
    "maxStops": 1,
    "airlines": ["UA", "AA"],
    "maxPrice": 1000
  }
}
```

**Caching Strategy:**
- L1: Application-level cache (Caffeine/Guava) - 5 min TTL
- L2: Redis cache - 15 min TTL
- Cache key: `search:{origin}:{dest}:{date}:{passengers}:{class}`
- Invalidation: Time-based + event-driven (price changes)

**Cache Key Examples:**

```java
// Example 1: Basic search
// User searches: JFK to LAX, Feb 15 2026, 2 adults, Economy
String cacheKey1 = "search:JFK:LAX:2026-02-15:2A-0C-0I:economy";

// Example 2: With children and infants
// User searches: ORD to LHR, Mar 10 2026, 2 adults, 1 child, 1 infant, Business
String cacheKey2 = "search:ORD:LHR:2026-03-10:2A-1C-1I:business";

// Example 3: Solo traveler
// User searches: SFO to NRT, Apr 5 2026, 1 adult, Premium Economy
String cacheKey3 = "search:SFO:NRT:2026-04-05:1A-0C-0I:premium_economy";

// Example 4: Family trip
// User searches: MIA to CDG, May 20 2026, 2 adults, 3 children, Economy
String cacheKey4 = "search:MIA:CDG:2026-05-20:2A-3C-0I:economy";

// Implementation
@Service
public class FlightSearchCacheService {
    
    @Autowired
    private RedisTemplate<String, String> redisTemplate;
    
    private static final int CACHE_TTL_MINUTES = 15;
    
    // Generate cache key from search request
    public String generateCacheKey(FlightSearchRequest request) {
        return String.format("search:%s:%s:%s:%dA-%dC-%dI:%s",
            request.getOrigin(),
            request.getDestination(),
            request.getDepartureDate(),
            request.getPassengers().getAdults(),
            request.getPassengers().getChildren(),
            request.getPassengers().getInfants(),
            request.getCabinClass().toLowerCase()
        );
    }
    
    // Try to get from cache
    public Optional<FlightSearchResult> getFromCache(String cacheKey) {
        String cachedJson = redisTemplate.opsForValue().get(cacheKey);
        if (cachedJson != null) {
            logger.info("Cache HIT for key: {}", cacheKey);
            return Optional.of(objectMapper.readValue(cachedJson, FlightSearchResult.class));
        }
        logger.info("Cache MISS for key: {}", cacheKey);
        return Optional.empty();
    }
    
    // Store in cache
    public void storeInCache(String cacheKey, FlightSearchResult result) {
        String json = objectMapper.writeValueAsString(result);
        redisTemplate.opsForValue().set(
            cacheKey, 
            json, 
            CACHE_TTL_MINUTES, 
            TimeUnit.MINUTES
        );
        logger.info("Cached result for key: {} with TTL: {} minutes", 
            cacheKey, CACHE_TTL_MINUTES);
    }
    
    // Invalidate cache when prices change
    public void invalidateRoute(String origin, String destination, LocalDate date) {
        // Pattern matching to delete all related keys
        String pattern = String.format("search:%s:%s:%s:*", origin, destination, date);
        Set<String> keys = redisTemplate.keys(pattern);
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
            logger.info("Invalidated {} cache entries for route {}-{} on {}", 
                keys.size(), origin, destination, date);
        }
    }
}

// Usage in Search Service
@Service
public class FlightSearchService {
    
    @Autowired
    private FlightSearchCacheService cacheService;
    
    @Autowired
    private FlightDataProvider dataProvider;
    
    public FlightSearchResult searchFlights(FlightSearchRequest request) {
        // Generate cache key
        String cacheKey = cacheService.generateCacheKey(request);
        // Example: "search:JFK:LAX:2026-02-15:2A-0C-0I:economy"
        
        // Try cache first
        Optional<FlightSearchResult> cached = cacheService.getFromCache(cacheKey);
        if (cached.isPresent()) {
            return cached.get();
        }
        
        // Cache miss - fetch from data source
        FlightSearchResult result = dataProvider.search(request);
        
        // Store in cache for future requests
        cacheService.storeInCache(cacheKey, result);
        
        return result;
    }
}

// Real-world scenarios:

// Scenario 1: High-traffic route during peak hours
// Multiple users search JFK to LAX for the same date
Request 1: search:JFK:LAX:2026-02-15:1A-0C-0I:economy (Cache MISS - fetches from DB)
Request 2: search:JFK:LAX:2026-02-15:1A-0C-0I:economy (Cache HIT - serves from Redis)
Request 3: search:JFK:LAX:2026-02-15:2A-0C-0I:economy (Cache MISS - different passengers)
Request 4: search:JFK:LAX:2026-02-15:1A-0C-0I:economy (Cache HIT - same as Request 1)

// Scenario 2: Price update triggers cache invalidation
Time 10:00 AM: User searches, result cached
Time 10:05 AM: Airline updates prices for JFK-LAX route
Time 10:05 AM: System invalidates cache keys: search:JFK:LAX:2026-02-15:*
Time 10:10 AM: Next search is Cache MISS, fetches fresh prices

// Scenario 3: Different cabin classes
search:SFO:NRT:2026-04-05:2A-0C-0I:economy       (Different cache entry)
search:SFO:NRT:2026-04-05:2A-0C-0I:business      (Different cache entry)
search:SFO:NRT:2026-04-05:2A-0C-0I:first         (Different cache entry)

// Monitoring cache performance
@Component
public class CacheMetrics {
    
    private final MeterRegistry registry;
    private Counter cacheHits;
    private Counter cacheMisses;
    
    public CacheMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.cacheHits = Counter.builder("cache.hits")
            .tag("cache", "flight_search")
            .register(registry);
        this.cacheMisses = Counter.builder("cache.misses")
            .tag("cache", "flight_search")
            .register(registry);
    }
    
    public void recordCacheHit() {
        cacheHits.increment();
    }
    
    public void recordCacheMiss() {
        cacheMisses.increment();
    }
    
    public double getCacheHitRatio() {
        double hits = cacheHits.count();
        double misses = cacheMisses.count();
        return hits / (hits + misses);
    }
}
```

**Benefits of this caching approach:**
- Reduces database load by 70-80% for popular routes
- Sub-50ms response time for cached results
- Automatic invalidation ensures price accuracy
- Separate cache entries for different passenger combinations
- Easy to monitor and optimize cache hit ratio

### 3.2 Inventory Service

**Responsibilities:**
- Real-time seat availability tracking
- Inventory locking during booking
- Synchronization with airline systems

**Database Schema:**
```sql
-- Flights table
CREATE TABLE flights (
    flight_id UUID PRIMARY KEY,
    flight_number VARCHAR(10) NOT NULL,
    airline_code VARCHAR(3) NOT NULL,
    origin VARCHAR(3) NOT NULL,
    destination VARCHAR(3) NOT NULL,
    departure_time TIMESTAMP NOT NULL,
    arrival_time TIMESTAMP NOT NULL,
    aircraft_type VARCHAR(50),
    status VARCHAR(20),
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    INDEX idx_route_date (origin, destination, departure_time)
);

-- Inventory table
CREATE TABLE flight_inventory (
    inventory_id UUID PRIMARY KEY,
    flight_id UUID REFERENCES flights(flight_id),
    class_type VARCHAR(20) NOT NULL,
    total_seats INT NOT NULL,
    available_seats INT NOT NULL,
    price DECIMAL(10,2) NOT NULL,
    version INT NOT NULL DEFAULT 0, -- Optimistic locking
    updated_at TIMESTAMP DEFAULT NOW(),
    UNIQUE(flight_id, class_type)
);

-- Seat locks table (temporary holds)
CREATE TABLE seat_locks (
    lock_id UUID PRIMARY KEY,
    inventory_id UUID REFERENCES flight_inventory(inventory_id),
    session_id VARCHAR(100) NOT NULL,
    seats_locked INT NOT NULL,
    locked_at TIMESTAMP DEFAULT NOW(),
    expires_at TIMESTAMP NOT NULL,
    INDEX idx_expiry (expires_at)
);

-- ============================================
-- SAMPLE DATA ENTRIES
-- ============================================

-- Insert sample flights
INSERT INTO flights (flight_id, flight_number, airline_code, origin, destination, departure_time, arrival_time, aircraft_type, status, created_at, updated_at) VALUES
-- United Airlines flights
('a1b2c3d4-e5f6-4789-a1b2-c3d4e5f6a7b8', 'UA1234', 'UA', 'JFK', 'LAX', '2026-02-15 08:00:00', '2026-02-15 11:30:00', 'Boeing 777-300ER', 'SCHEDULED', NOW(), NOW()),
('b2c3d4e5-f6a7-4890-b2c3-d4e5f6a7b8c9', 'UA5678', 'UA', 'LAX', 'JFK', '2026-02-15 14:00:00', '2026-02-15 22:15:00', 'Boeing 787-9', 'SCHEDULED', NOW(), NOW()),
('c3d4e5f6-a7b8-4901-c3d4-e5f6a7b8c9d0', 'UA9012', 'UA', 'ORD', 'LHR', '2026-03-10 17:30:00', '2026-03-11 07:45:00', 'Boeing 777-200', 'SCHEDULED', NOW(), NOW()),

-- American Airlines flights
('d4e5f6a7-b8c9-4012-d4e5-f6a7b8c9d0e1', 'AA2345', 'AA', 'MIA', 'CDG', '2026-05-20 19:00:00', '2026-05-21 09:30:00', 'Airbus A330-300', 'SCHEDULED', NOW(), NOW()),
('e5f6a7b8-c9d0-4123-e5f6-a7b8c9d0e1f2', 'AA6789', 'AA', 'DFW', 'NRT', '2026-04-05 13:45:00', '2026-04-06 17:30:00', 'Boeing 787-8', 'SCHEDULED', NOW(), NOW()),

-- Delta Air Lines flights
('f6a7b8c9-d0e1-4234-f6a7-b8c9d0e1f2a3', 'DL3456', 'DL', 'ATL', 'CDG', '2026-06-12 18:00:00', '2026-06-13 08:15:00', 'Airbus A350-900', 'SCHEDULED', NOW(), NOW()),
('a7b8c9d0-e1f2-4345-a7b8-c9d0e1f2a3b4', 'DL7890', 'DL', 'SEA', 'ICN', '2026-07-22 01:30:00', '2026-07-23 05:45:00', 'Airbus A330-900neo', 'SCHEDULED', NOW(), NOW()),

-- Southwest Airlines (domestic)
('b8c9d0e1-f2a3-4456-b8c9-d0e1f2a3b4c5', 'WN1122', 'WN', 'LAX', 'LAS', '2026-02-20 10:00:00', '2026-02-20 11:15:00', 'Boeing 737-800', 'SCHEDULED', NOW(), NOW()),
('c9d0e1f2-a3b4-4567-c9d0-e1f2a3b4c5d6', 'WN3344', 'WN', 'DEN', 'PHX', '2026-03-15 14:30:00', '2026-03-15 16:00:00', 'Boeing 737 MAX 8', 'SCHEDULED', NOW(), NOW()),

-- JetBlue Airways
('d0e1f2a3-b4c5-4678-d0e1-f2a3b4c5d6e7', 'B61234', 'B6', 'BOS', 'MCO', '2026-04-10 07:00:00', '2026-04-10 10:30:00', 'Airbus A321', 'SCHEDULED', NOW(), NOW());

-- Insert inventory for each flight (Economy, Premium Economy, Business, First Class)

-- UA1234: JFK to LAX (Boeing 777-300ER - 364 seats)
INSERT INTO flight_inventory (inventory_id, flight_id, class_type, total_seats, available_seats, price, version, updated_at) VALUES
('inv-001', 'a1b2c3d4-e5f6-4789-a1b2-c3d4e5f6a7b8', 'ECONOMY', 264, 180, 299.99, 0, NOW()),
('inv-002', 'a1b2c3d4-e5f6-4789-a1b2-c3d4e5f6a7b8', 'PREMIUM_ECONOMY', 38, 25, 549.99, 0, NOW()),
('inv-003', 'a1b2c3d4-e5f6-4789-a1b2-c3d4e5f6a7b8', 'BUSINESS', 50, 32, 1299.99, 0, NOW()),
('inv-004', 'a1b2c3d4-e5f6-4789-a1b2-c3d4e5f6a7b8', 'FIRST', 12, 8, 2499.99, 0, NOW());

-- UA5678: LAX to JFK (Boeing 787-9 - 252 seats)
INSERT INTO flight_inventory (inventory_id, flight_id, class_type, total_seats, available_seats, price, version, updated_at) VALUES
('inv-005', 'b2c3d4e5-f6a7-4890-b2c3-d4e5f6a7b8c9', 'ECONOMY', 176, 95, 319.99, 0, NOW()),
('inv-006', 'b2c3d4e5-f6a7-4890-b2c3-d4e5f6a7b8c9', 'PREMIUM_ECONOMY', 32, 18, 589.99, 0, NOW()),
('inv-007', 'b2c3d4e5-f6a7-4890-b2c3-d4e5f6a7b8c9', 'BUSINESS', 44, 28, 1399.99, 0, NOW());

-- UA9012: ORD to LHR (Boeing 777-200 - 269 seats)
INSERT INTO flight_inventory (inventory_id, flight_id, class_type, total_seats, available_seats, price, version, updated_at) VALUES
('inv-008', 'c3d4e5f6-a7b8-4901-c3d4-e5f6a7b8c9d0', 'ECONOMY', 203, 145, 649.99, 0, NOW()),
('inv-009', 'c3d4e5f6-a7b8-4901-c3d4-e5f6a7b8c9d0', 'BUSINESS', 50, 35, 3299.99, 0, NOW()),
('inv-010', 'c3d4e5f6-a7b8-4901-c3d4-e5f6a7b8c9d0', 'FIRST', 16, 12, 5999.99, 0, NOW());

-- AA2345: MIA to CDG (Airbus A330-300 - 287 seats)
INSERT INTO flight_inventory (inventory_id, flight_id, class_type, total_seats, available_seats, price, version, updated_at) VALUES
('inv-011', 'd4e5f6a7-b8c9-4012-d4e5-f6a7b8c9d0e1', 'ECONOMY', 237, 168, 789.99, 0, NOW()),
('inv-012', 'd4e5f6a7-b8c9-4012-d4e5-f6a7b8c9d0e1', 'BUSINESS', 50, 38, 3599.99, 0, NOW());

-- AA6789: DFW to NRT (Boeing 787-8 - 226 seats)
INSERT INTO flight_inventory (inventory_id, flight_id, class_type, total_seats, available_seats, price, version, updated_at) VALUES
('inv-013', 'e5f6a7b8-c9d0-4123-e5f6-a7b8c9d0e1f2', 'ECONOMY', 176, 92, 1299.99, 0, NOW()),
('inv-014', 'e5f6a7b8-c9d0-4123-e5f6-a7b8c9d0e1f2', 'BUSINESS', 50, 41, 4899.99, 0, NOW());

-- DL3456: ATL to CDG (Airbus A350-900 - 306 seats)
INSERT INTO flight_inventory (inventory_id, flight_id, class_type, total_seats, available_seats, price, version, updated_at) VALUES
('inv-015', 'f6a7b8c9-d0e1-4234-f6a7-b8c9d0e1f2a3', 'ECONOMY', 226, 156, 699.99, 0, NOW()),
('inv-016', 'f6a7b8c9-d0e1-4234-f6a7-b8c9d0e1f2a3', 'PREMIUM_ECONOMY', 32, 22, 1199.99, 0, NOW()),
('inv-017', 'f6a7b8c9-d0e1-4234-f6a7-b8c9d0e1f2a3', 'BUSINESS', 48, 36, 3799.99, 0, NOW());

-- DL7890: SEA to ICN (Airbus A330-900neo - 277 seats)
INSERT INTO flight_inventory (inventory_id, flight_id, class_type, total_seats, available_seats, price, version, updated_at) VALUES
('inv-018', 'a7b8c9d0-e1f2-4345-a7b8-c9d0e1f2a3b4', 'ECONOMY', 217, 183, 1499.99, 0, NOW()),
('inv-019', 'a7b8c9d0-e1f2-4345-a7b8-c9d0e1f2a3b4', 'BUSINESS', 60, 48, 5299.99, 0, NOW());

-- WN1122: LAX to LAS (Boeing 737-800 - 175 seats, Economy only)
INSERT INTO flight_inventory (inventory_id, flight_id, class_type, total_seats, available_seats, price, version, updated_at) VALUES
('inv-020', 'b8c9d0e1-f2a3-4456-b8c9-d0e1f2a3b4c5', 'ECONOMY', 175, 88, 79.99, 0, NOW());

-- WN3344: DEN to PHX (Boeing 737 MAX 8 - 175 seats, Economy only)
INSERT INTO flight_inventory (inventory_id, flight_id, class_type, total_seats, available_seats, price, version, updated_at) VALUES
('inv-021', 'c9d0e1f2-a3b4-4567-c9d0-e1f2a3b4c5d6', 'ECONOMY', 175, 124, 89.99, 0, NOW());

-- B61234: BOS to MCO (Airbus A321 - 200 seats)
INSERT INTO flight_inventory (inventory_id, flight_id, class_type, total_seats, available_seats, price, version, updated_at) VALUES
('inv-022', 'd0e1f2a3-b4c5-4678-d0e1-f2a3b4c5d6e7', 'ECONOMY', 162, 127, 149.99, 0, NOW()),
('inv-023', 'd0e1f2a3-b4c5-4678-d0e1-f2a3b4c5d6e7', 'PREMIUM_ECONOMY', 38, 31, 249.99, 0, NOW());

-- Insert sample seat locks (active booking sessions)
INSERT INTO seat_locks (lock_id, inventory_id, session_id, seats_locked, locked_at, expires_at) VALUES
-- User currently booking 2 seats on UA1234 Economy
('lock-001', 'inv-001', 'session-abc123', 2, NOW(), NOW() + INTERVAL '15 minutes'),

-- User holding 4 seats on AA2345 Economy
('lock-002', 'inv-011', 'session-def456', 4, NOW(), NOW() + INTERVAL '15 minutes'),

-- Business class booking in progress on DL3456
('lock-003', 'inv-017', 'session-ghi789', 1, NOW(), NOW() + INTERVAL '15 minutes'),

-- Expired lock (should be cleaned up by background job)
('lock-004', 'inv-020', 'session-jkl012', 3, NOW() - INTERVAL '20 minutes', NOW() - INTERVAL '5 minutes');

-- ============================================
-- QUERY EXAMPLES
-- ============================================

-- Query 1: Find all available flights from JFK to LAX on a specific date
SELECT 
    f.flight_number,
    f.airline_code,
    f.departure_time,
    f.arrival_time,
    fi.class_type,
    fi.available_seats,
    fi.price
FROM flights f
JOIN flight_inventory fi ON f.flight_id = fi.flight_id
WHERE f.origin = 'JFK'
  AND f.destination = 'LAX'
  AND DATE(f.departure_time) = '2026-02-15'
  AND fi.available_seats > 0
  AND f.status = 'SCHEDULED'
ORDER BY f.departure_time, fi.price;

-- Query 2: Get cheapest economy flights for a route
SELECT 
    f.flight_number,
    f.airline_code,
    f.departure_time,
    f.arrival_time,
    fi.price,
    fi.available_seats
FROM flights f
JOIN flight_inventory fi ON f.flight_id = fi.flight_id
WHERE f.origin = 'ATL'
  AND f.destination = 'CDG'
  AND fi.class_type = 'ECONOMY'
  AND fi.available_seats > 0
  AND f.status = 'SCHEDULED'
ORDER BY fi.price ASC
LIMIT 5;

-- Query 3: Check seat availability considering locks
SELECT 
    fi.inventory_id,
    fi.class_type,
    fi.available_seats,
    COALESCE(SUM(sl.seats_locked), 0) as currently_locked,
    fi.available_seats - COALESCE(SUM(sl.seats_locked), 0) as truly_available
FROM flight_inventory fi
LEFT JOIN seat_locks sl ON fi.inventory_id = sl.inventory_id 
    AND sl.expires_at > NOW()
WHERE fi.flight_id = 'a1b2c3d4-e5f6-4789-a1b2-c3d4e5f6a7b8'
GROUP BY fi.inventory_id, fi.class_type, fi.available_seats;

-- Query 4: Cleanup expired locks (background job)
DELETE FROM seat_locks
WHERE expires_at < NOW();

-- Query 5: Get all flights with low availability (less than 10 seats)
SELECT 
    f.flight_number,
    f.airline_code,
    f.origin,
    f.destination,
    f.departure_time,
    fi.class_type,
    fi.available_seats
FROM flights f
JOIN flight_inventory fi ON f.flight_id = fi.flight_id
WHERE fi.available_seats < 10
  AND fi.available_seats > 0
  AND f.departure_time > NOW()
ORDER BY fi.available_seats ASC;

-- Query 6: Revenue analysis per flight
SELECT 
    f.flight_number,
    f.airline_code,
    f.origin || '-' || f.destination as route,
    SUM((fi.total_seats - fi.available_seats) * fi.price) as revenue,
    SUM(fi.total_seats - fi.available_seats) as seats_sold,
    SUM(fi.total_seats) as total_capacity,
    ROUND(100.0 * SUM(fi.total_seats - fi.available_seats) / SUM(fi.total_seats), 2) as load_factor
FROM flights f
JOIN flight_inventory fi ON f.flight_id = fi.flight_id
GROUP BY f.flight_id, f.flight_number, f.airline_code, f.origin, f.destination
ORDER BY revenue DESC;
```

**Concurrency Control:**
```java
// Optimistic locking for inventory updates
@Transactional
public boolean reserveSeats(UUID inventoryId, int count) {
    String sql = "UPDATE flight_inventory " +
                 "SET available_seats = available_seats - ?, " +
                 "    version = version + 1 " +
                 "WHERE inventory_id = ? " +
                 "  AND available_seats >= ? " +
                 "  AND version = ?";
    
    int updated = jdbcTemplate.update(sql, 
        count, inventoryId, count, currentVersion);
    
    return updated > 0;
}
```

***
<html><head></head><body><h1>Seat Locks Table - Complete Guide</h1>
<h2>1. Purpose &amp; Problem It Solves</h2>
<h3>The Problem: Double Booking</h3>
<p>Imagine this scenario <strong>without</strong> seat locks:</p>
<pre><code>Timeline:
10:00:00 - User A searches for flight UA1234 → sees 5 seats available
10:00:05 - User B searches for same flight → sees 5 seats available
10:00:10 - User A adds 3 seats to cart and goes to payment page
10:00:15 - User B adds 3 seats to cart and goes to payment page
10:00:20 - User A completes payment → system tries to book 3 seats
10:00:25 - User B completes payment → system tries to book 3 seats
❌ PROBLEM: Only 5 seats exist, but 6 seats were "sold"!
</code></pre>
<h3>The Solution: Temporary Seat Locks</h3>
<p>The <code>seat_locks</code> table creates <strong>temporary reservations</strong> that prevent this double-booking during the checkout process.</p>
<pre><code>Timeline WITH seat locks:
10:00:00 - User A searches for flight UA1234 → sees 5 seats available
10:00:10 - User A adds 3 seats to cart
          → System creates lock: 3 seats locked, expires in 15 minutes
          → Available seats: 5 - 3 = 2 remaining
10:00:15 - User B searches for same flight → sees only 2 seats available
10:00:20 - User B adds 2 seats to cart
          → System creates lock: 2 seats locked
          → Available seats: 0 remaining
10:00:25 - User C searches → sees "SOLD OUT"
✅ SOLUTION: No double booking possible!
</code></pre>
<h2>2. Table Structure Explained</h2>
<pre><code class="language-sql">CREATE TABLE seat_locks (
    lock_id UUID PRIMARY KEY,              -- Unique identifier for each lock
    inventory_id UUID REFERENCES flight_inventory(inventory_id), -- Which flight/class
    session_id VARCHAR(100) NOT NULL,      -- Which user/browser session
    seats_locked INT NOT NULL,             -- How many seats are held
    locked_at TIMESTAMP DEFAULT NOW(),     -- When the lock was created
    expires_at TIMESTAMP NOT NULL,         -- When the lock expires
    INDEX idx_expiry (expires_at)          -- Fast cleanup of expired locks
);
</code></pre>
<h3>Field-by-Field Explanation</h3>

Field | Purpose | Example Value
-- | -- | --
lock_id | Unique ID for this specific lock | 550e8400-e29b-41d4-a716-446655440000
inventory_id | Links to specific flight + cabin class | inv-001 (UA1234 Economy)
session_id | Identifies which user holds the lock | user_123_session_abc or browser session ID
seats_locked | Number of seats temporarily reserved | 2 (holding 2 seats)
locked_at | When the reservation started | 2026-01-11 10:30:00
expires_at | When the reservation expires | 2026-01-11 10:45:00 (15 min later)


<h2>3. Real-World User Journey</h2>
<h3>Step-by-Step Booking Process</h3>
<pre><code>┌─────────────────────────────────────────────────────────────┐
│ Step 1: User Searches for Flights                          │
│ - User searches JFK → LAX on Feb 15                        │
│ - System shows available flights                            │
│ - NO LOCKS YET                                              │
└─────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────┐
│ Step 2: User Selects Flight &amp; Seats                        │
│ - User clicks "Book" on UA1234, selects 2 economy seats    │
│ - System checks: available_seats &gt;= 2? ✓ Yes               │
│                                                              │
│ SQL EXECUTED:                                               │
│ INSERT INTO seat_locks (                                    │
│   lock_id, inventory_id, session_id,                        │
│   seats_locked, locked_at, expires_at                       │
│ ) VALUES (                                                  │
│   gen_random_uuid(),                                        │
│   'inv-001',                   -- UA1234 Economy            │
│   'session-abc123',            -- User's session            │
│   2,                           -- 2 seats                   │
│   NOW(),                                                    │
│   NOW() + INTERVAL '15 minutes'                             │
│ );                                                          │
│                                                              │
│ LOCK CREATED! ✓                                             │
└─────────────────────────────────────────────────────────────┘
                            ↓
┌─────────────────────────────────────────────────────────────┐
│ Step 3: User on Payment Page (0-15 minutes)                │
│ - User fills in passenger details                           │
│ - User enters payment information                           │
│ - Seats remain LOCKED during this time                      │
│ - Other users CANNOT book these seats                       │
│                                                              │
│ Timer: 14:23 remaining ⏰                                   │
└─────────────────────────────────────────────────────────────┘
                            ↓
                    ┌───────┴────────┐
                    │                │
        ┌───────────▼──────┐  ┌─────▼────────────┐
        │ Option A:        │  │ Option B:        │
        │ Payment Success  │  │ User Abandons/   │
        │                  │  │ Time Expires     │
        └───────┬──────────┘  └─────┬────────────┘
                │                   │
                ↓                   ↓
    ┌───────────────────┐   ┌──────────────────┐
    │ Confirm Booking   │   │ Release Lock     │
    │ - Delete lock     │   │ - Delete lock    │
    │ - Reduce inventory│   │ - Seats available│
    └───────────────────┘   └──────────────────┘
</code></pre>
<h2>4. Code Implementation</h2>
<h3>Creating a Seat Lock (Java/Spring Boot)</h3>
<pre><code class="language-java">@Service
public class SeatLockService {
    
    @Autowired
    private JdbcTemplate jdbcTemplate;
    
    private static final int LOCK_DURATION_MINUTES = 15;
    
    /**
     * Attempts to lock seats for a user session
     * Returns true if successful, false if not enough seats
     */
    @Transactional
    public boolean lockSeats(UUID inventoryId, String sessionId, int seatsRequested) {
        // 1. Check if enough seats are available (considering existing locks)
        int availableSeats = getAvailableSeats(inventoryId);
        
        if (availableSeats &lt; seatsRequested) {
            logger.warn("Insufficient seats. Available: {}, Requested: {}", 
                availableSeats, seatsRequested);
            return false;
        }
        
        // 2. Create the lock
        String sql = """
            INSERT INTO seat_locks (
                lock_id, inventory_id, session_id, 
                seats_locked, locked_at, expires_at
            ) VALUES (?, ?, ?, ?, NOW(), NOW() + INTERVAL '15 minutes')
            """;
        
        UUID lockId = UUID.randomUUID();
        jdbcTemplate.update(sql, 
            lockId, inventoryId, sessionId, seatsRequested);
        
        logger.info("Created seat lock {} for {} seats, session: {}", 
            lockId, seatsRequested, sessionId);
        
        return true;
    }
    
    /**
     * Calculates truly available seats 
     * (total available - currently locked)
     */
    private int getAvailableSeats(UUID inventoryId) {
        String sql = """
            SELECT 
                fi.available_seats - COALESCE(SUM(sl.seats_locked), 0) 
            FROM flight_inventory fi
            LEFT JOIN seat_locks sl 
                ON fi.inventory_id = sl.inventory_id 
                AND sl.expires_at &gt; NOW()
            WHERE fi.inventory_id = ?
            GROUP BY fi.available_seats
            """;
        
        return jdbcTemplate.queryForObject(sql, Integer.class, inventoryId);
    }
    
    /**
     * Releases lock when booking is confirmed
     */
    @Transactional
    public void releaseLock(String sessionId) {
        String sql = "DELETE FROM seat_locks WHERE session_id = ?";
        int deleted = jdbcTemplate.update(sql, sessionId);
        logger.info("Released {} seat lock(s) for session: {}", deleted, sessionId);
    }
    
    /**
     * Extends lock if user needs more time
     */
    @Transactional
    public boolean extendLock(String sessionId, int additionalMinutes) {
        String sql = """
            UPDATE seat_locks 
            SET expires_at = expires_at + INTERVAL '? minutes'
            WHERE session_id = ? 
              AND expires_at &gt; NOW()
            """;
        
        int updated = jdbcTemplate.update(sql, additionalMinutes, sessionId);
        return updated &gt; 0;
    }
}
</code></pre>
<h3>Background Job: Cleanup Expired Locks</h3>
<pre><code class="language-java">@Component
public class SeatLockCleanupJob {
    
    @Autowired
    private JdbcTemplate jdbcTemplate;
    
    /**
     * Runs every minute to clean up expired locks
     * This frees up seats that users abandoned
     */
    @Scheduled(cron = "0 * * * * *") // Every minute
    public void cleanupExpiredLocks() {
        String sql = "DELETE FROM seat_locks WHERE expires_at &lt; NOW()";
        
        int deleted = jdbcTemplate.update(sql);
        
        if (deleted &gt; 0) {
            logger.info("Cleaned up {} expired seat locks", deleted);
            
            // Optional: Send metrics for monitoring
            metricsService.recordExpiredLocks(deleted);
        }
    }
    
    /**
     * More aggressive cleanup for very old locks (backup)
     */
    @Scheduled(cron = "0 0 * * * *") // Every hour
    public void cleanupOldLocks() {
        String sql = """
            DELETE FROM seat_locks 
            WHERE locked_at &lt; NOW() - INTERVAL '1 hour'
            """;
        
        int deleted = jdbcTemplate.update(sql);
        
        if (deleted &gt; 0) {
            logger.warn("Cleaned up {} very old seat locks (possible system issue)", 
                deleted);
        }
    }
}
</code></pre>
<h2>5. Practical Examples</h2>
<h3>Example 1: Normal Booking Flow</h3>
<pre><code class="language-sql">-- User starts booking at 10:00:00
INSERT INTO seat_locks VALUES (
    'lock-001',
    'inv-001',           -- UA1234 Economy
    'session-abc123',
    2,                   -- 2 seats
    '2026-01-11 10:00:00',
    '2026-01-11 10:15:00'  -- Expires in 15 min
);

-- At 10:05:00, check what other users see:
SELECT 
    fi.available_seats - COALESCE(SUM(sl.seats_locked), 0) as available_now
FROM flight_inventory fi
LEFT JOIN seat_locks sl ON fi.inventory_id = sl.inventory_id 
    AND sl.expires_at &gt; NOW()
WHERE fi.inventory_id = 'inv-001'
GROUP BY fi.available_seats;

-- Result: If inventory had 180 seats, now shows 178 available

-- At 10:12:00, user completes payment:
DELETE FROM seat_locks WHERE session_id = 'session-abc123';

UPDATE flight_inventory 
SET available_seats = available_seats - 2,
    version = version + 1
WHERE inventory_id = 'inv-001';

-- Seats now permanently reserved in inventory
</code></pre>
<h3>Example 2: User Abandons Booking</h3>
<pre><code class="language-sql">-- User starts booking at 10:00:00
INSERT INTO seat_locks VALUES (
    'lock-002',
    'inv-001',
    'session-def456',
    3,
    '2026-01-11 10:00:00',
    '2026-01-11 10:15:00'
);

-- User closes browser and leaves...

-- At 10:16:00, cleanup job runs:
DELETE FROM seat_locks WHERE expires_at &lt; NOW();
-- lock-002 is deleted automatically

-- Seats are now available for other users again!
</code></pre>
<h3>Example 3: Multiple Concurrent Users</h3>
<pre><code class="language-sql">-- 10:00 - User A locks 2 seats
INSERT INTO seat_locks VALUES 
    ('lock-a', 'inv-001', 'session-aaa', 2, NOW(), NOW() + INTERVAL '15 min');

-- 10:02 - User B locks 3 seats  
INSERT INTO seat_locks VALUES 
    ('lock-b', 'inv-001', 'session-bbb', 3, NOW(), NOW() + INTERVAL '15 min');

-- 10:03 - User C locks 1 seat
INSERT INTO seat_locks VALUES 
    ('lock-c', 'inv-001', 'session-ccc', 1, NOW(), NOW() + INTERVAL '15 min');

-- Current state:
SELECT 
    fi.available_seats as total_available,
    COALESCE(SUM(sl.seats_locked), 0) as currently_locked,
    fi.available_seats - COALESCE(SUM(sl.seats_locked), 0) as truly_available
FROM flight_inventory fi
LEFT JOIN seat_locks sl ON fi.inventory_id = sl.inventory_id 
    AND sl.expires_at &gt; NOW()
WHERE fi.inventory_id = 'inv-001'
GROUP BY fi.available_seats;

-- Result:
-- total_available: 180
-- currently_locked: 6 (2+3+1)
-- truly_available: 174
</code></pre>
<h2>6. Edge Cases &amp; Handling</h2>
<h3>Case 1: User Has Multiple Tabs Open</h3>
<pre><code class="language-java">@Service
public class SessionLockManager {
    
    /**
     * Prevent user from locking more seats than they should
     */
    @Transactional
    public boolean lockSeats(UUID inventoryId, String sessionId, int seats) {
        // Check if this session already has a lock
        String checkSql = """
            SELECT COUNT(*) FROM seat_locks 
            WHERE session_id = ? AND expires_at &gt; NOW()
            """;
        
        int existingLocks = jdbcTemplate.queryForObject(checkSql, 
            Integer.class, sessionId);
        
        if (existingLocks &gt; 0) {
            logger.warn("Session {} already has active locks", sessionId);
            return false; // Prevent duplicate locks
        }
        
        // Proceed with normal locking...
        return createLock(inventoryId, sessionId, seats);
    }
}
</code></pre>
<h3>Case 2: Lock Extension for Slow Users</h3>
<pre><code class="language-java">@RestController
public class BookingController {
    
    /**
     * User can request more time if needed
     * Maximum 2 extensions allowed
     */
    @PostMapping("/api/v1/locks/extend")
    public ResponseEntity&lt;LockExtensionResponse&gt; extendLock(
            @RequestHeader("X-Session-ID") String sessionId) {
        
        // Check how many extensions already happened
        String sql = """
            SELECT locked_at, expires_at 
            FROM seat_locks 
            WHERE session_id = ? AND expires_at &gt; NOW()
            """;
        
        Map&lt;String, Object&gt; lock = jdbcTemplate.queryForMap(sql, sessionId);
        
        Timestamp lockedAt = (Timestamp) lock.get("locked_at");
        Timestamp expiresAt = (Timestamp) lock.get("expires_at");
        
        long totalMinutes = ChronoUnit.MINUTES.between(
            lockedAt.toInstant(), expiresAt.toInstant());
        
        if (totalMinutes &gt;= 30) { // Max 30 minutes total
            return ResponseEntity.badRequest()
                .body(new LockExtensionResponse(false, 
                    "Maximum extension time reached"));
        }
        
        // Grant 10 more minutes
        boolean extended = seatLockService.extendLock(sessionId, 10);
        
        return ResponseEntity.ok(
            new LockExtensionResponse(extended, "Lock extended by 10 minutes"));
    }
}
</code></pre>
<h3>Case 3: System Crash Recovery</h3>
<pre><code class="language-sql">-- On system restart, identify orphaned locks
-- (locks that should have been cleaned up)

SELECT 
    sl.lock_id,
    sl.session_id,
    sl.seats_locked,
    sl.locked_at,
    sl.expires_at,
    AGE(NOW(), sl.locked_at) as lock_age
FROM seat_locks sl
WHERE sl.locked_at &lt; NOW() - INTERVAL '1 hour'
ORDER BY sl.locked_at;

-- Clean them up
DELETE FROM seat_locks 
WHERE locked_at &lt; NOW() - INTERVAL '1 hour';
</code></pre>
<h2>7. Monitoring &amp; Alerts</h2>
<h3>Key Metrics to Track</h3>
<pre><code class="language-java">@Component
public class SeatLockMetrics {
    
    private final MeterRegistry registry;
    
    // Track lock creation rate
    public void recordLockCreated(UUID inventoryId) {
        registry.counter("seat_locks.created",
            "inventory_id", inventoryId.toString()).increment();
    }
    
    // Track lock success vs failure rate
    public void recordLockAttempt(boolean success) {
        registry.counter("seat_locks.attempts",
            "success", String.valueOf(success)).increment();
    }
    
    // Track average lock duration
    public void recordLockDuration(long milliseconds) {
        registry.timer("seat_locks.duration").record(
            Duration.ofMillis(milliseconds));
    }
    
    // Track expired locks (users who abandoned)
    public void recordExpiredLocks(int count) {
        registry.counter("seat_locks.expired").increment(count);
    }
}
</code></pre>
<h3>Alert Rules</h3>
<pre><code class="language-yaml">alerts:
  - name: HighLockFailureRate
    condition: seat_locks.attempts{success="false"} / seat_locks.attempts &gt; 0.3
    message: "Over 30% of lock attempts failing - possible inventory issues"
    
  - name: HighAbandonmentRate
    condition: seat_locks.expired / seat_locks.created &gt; 0.5
    message: "Over 50% of users abandoning bookings - UX issue?"
    
  - name: StuckLocks
    condition: count(seat_locks where lock_age &gt; 1 hour) &gt; 10
    message: "Multiple locks stuck for over 1 hour - system issue"
</code></pre>
<h2>8. Benefits Summary</h2>
<p>✅ <strong>Prevents double booking</strong> - No two users can book the same seat
✅ <strong>Fair queuing</strong> - First come, first served during checkout
✅ <strong>Automatic cleanup</strong> - Abandoned locks expire automatically
✅ <strong>Better user experience</strong> - Shows accurate availability in real-time
✅ <strong>Protects revenue</strong> - Prevents overselling and angry customers
✅ <strong>Scalable</strong> - Works with high concurrent user loads</p>
<h2>9. Common Questions</h2>
<p><strong>Q: Why not just reduce inventory immediately when user clicks "Book"?</strong>
A: If user abandons, we'd need to add seats back, which is complex and error-prone.</p>
<p><strong>Q: Why 15 minutes expiration?</strong>
A: Industry standard. Long enough for payment, short enough to prevent inventory hoarding.</p>
<p><strong>Q: What if system crashes during cleanup?</strong>
A: On restart, a recovery job deletes all locks older than 1 hour as a safety measure.</p>
<p><strong>Q: Can users extend their lock indefinitely?</strong>
A: No, maximum 2 extensions (30 minutes total) to prevent abuse.</p>
<p><strong>Q: What if two users try to lock the last seat simultaneously?</strong>
A: Database transaction isolation ensures only one succeeds. The other gets "Sold out" message.</p></body></html>

### 3.3 Booking Service

**Responsibilities:**
- Booking creation and management
- Saga pattern for distributed transactions
- PNR (Passenger Name Record) generation

**Database Schema:**
```sql
-- Bookings table
CREATE TABLE bookings (
    booking_id UUID PRIMARY KEY,
    pnr VARCHAR(6) UNIQUE NOT NULL,
    user_id UUID NOT NULL,
    booking_status VARCHAR(20) NOT NULL,
    total_amount DECIMAL(10,2) NOT NULL,
    currency VARCHAR(3) DEFAULT 'USD',
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    INDEX idx_user (user_id),
    INDEX idx_pnr (pnr),
    INDEX idx_status (booking_status)
);

-- Booking flights (supports multi-city)
CREATE TABLE booking_flights (
    booking_flight_id UUID PRIMARY KEY,
    booking_id UUID REFERENCES bookings(booking_id),
    flight_id UUID REFERENCES flights(flight_id),
    inventory_id UUID REFERENCES flight_inventory(inventory_id),
    sequence_number INT NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);

-- Passengers
CREATE TABLE passengers (
    passenger_id UUID PRIMARY KEY,
    booking_id UUID REFERENCES bookings(booking_id),
    first_name VARCHAR(100) NOT NULL,
    last_name VARCHAR(100) NOT NULL,
    date_of_birth DATE NOT NULL,
    gender VARCHAR(10),
    passport_number VARCHAR(20),
    passport_expiry DATE,
    nationality VARCHAR(3),
    seat_number VARCHAR(5),
    created_at TIMESTAMP DEFAULT NOW()
);
```

**Booking Flow (Saga Pattern):**
```
1. Create Booking (PENDING)
   ↓ Success / ↓ Failure
2. Reserve Inventory → Compensate: Release Inventory
   ↓ Success / ↓ Failure
3. Process Payment → Compensate: Refund Payment
   ↓ Success / ↓ Failure
4. Confirm Booking → Compensate: Cancel Booking
   ↓ Success / ↓ Failure
5. Send Confirmation → Compensate: Send Cancellation
   ↓
6. Update Status (CONFIRMED)
```

**Implementation:**
```java
@Service
public class BookingSaga {
    
    @Transactional
    public BookingResult executeBooking(BookingRequest request) {
        SagaInstance saga = new SagaInstance();
        
        try {
            // Step 1: Create booking
            Booking booking = saga.execute(
                () -> createBooking(request),
                (booking) -> deleteBooking(booking.getId())
            );
            
            // Step 2: Lock inventory
            saga.execute(
                () -> inventoryService.lockSeats(request),
                (lock) -> inventoryService.releaseLock(lock.getId())
            );
            
            // Step 3: Process payment
            Payment payment = saga.execute(
                () -> paymentService.processPayment(booking),
                (payment) -> paymentService.refund(payment.getId())
            );
            
            // Step 4: Confirm with airline
            saga.execute(
                () -> airlineService.confirmBooking(booking),
                (confirmation) -> airlineService.cancelBooking(confirmation)
            );
            
            // Step 5: Send notifications
            notificationService.sendConfirmation(booking);
            
            saga.complete();
            return BookingResult.success(booking);
            
        } catch (Exception e) {
            saga.compensate();
            return BookingResult.failure(e.getMessage());
        }
    }
}
```

### 3.4 Payment Service

**Responsibilities:**
- Payment processing (credit card, PayPal, etc.)
- PCI DSS compliance
- Fraud detection
- Refund processing

**Technology Stack:**
- Payment Gateway: Stripe / Braintree / Adyen
- Fraud Detection: Stripe Radar / Custom ML models
- Database: PostgreSQL (encrypted sensitive data)

**Security Measures:**
```java
// Never store full credit card numbers
// Use tokenization via payment gateway

@Service
public class PaymentService {
    
    public PaymentResult processPayment(PaymentRequest request) {
        // 1. Tokenize card with payment gateway
        String token = stripeClient.createToken(
            request.getCardNumber(),
            request.getExpiry(),
            request.getCvv()
        );
        
        // 2. Fraud check
        FraudScore score = fraudDetection.analyze(request);
        if (score.getRisk() > THRESHOLD) {
            return PaymentResult.fraudSuspected();
        }
        
        // 3. Process payment
        Charge charge = stripeClient.charge(
            token,
            request.getAmount(),
            request.getCurrency()
        );
        
        // 4. Store only non-sensitive data
        paymentRepository.save(Payment.builder()
            .bookingId(request.getBookingId())
            .amount(request.getAmount())
            .currency(request.getCurrency())
            .gatewayChargeId(charge.getId())
            .lastFourDigits(request.getLastFour())
            .status("COMPLETED")
            .build());
        
        return PaymentResult.success(charge);
    }
}
```

**Database Schema:**
```sql
CREATE TABLE payments (
    payment_id UUID PRIMARY KEY,
    booking_id UUID REFERENCES bookings(booking_id),
    amount DECIMAL(10,2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    payment_method VARCHAR(50) NOT NULL,
    gateway_transaction_id VARCHAR(255),
    last_four_digits VARCHAR(4),
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMP DEFAULT NOW(),
    updated_at TIMESTAMP DEFAULT NOW(),
    INDEX idx_booking (booking_id)
);

-- Never store full card numbers or CVV
-- Use payment gateway tokens only
```

### 3.5 User Service

**Responsibilities:**
- User authentication and authorization
- Profile management
- Frequent flyer integration

**Technology Stack:**
- Authentication: JWT / OAuth 2.0
- Password Hashing: Bcrypt / Argon2
- Session Store: Redis

**Security Implementation:**
```java
@Service
public class AuthenticationService {
    
    public AuthResult authenticate(String email, String password) {
        User user = userRepository.findByEmail(email)
            .orElseThrow(() -> new AuthException("Invalid credentials"));
        
        // Verify password
        if (!passwordEncoder.matches(password, user.getPasswordHash())) {
            auditLog.recordFailedLogin(email);
            throw new AuthException("Invalid credentials");
        }
        
        // Check account status
        if (user.isLocked()) {
            throw new AuthException("Account locked");
        }
        
        // Generate JWT
        String token = jwtService.generateToken(user);
        
        // Store session
        sessionStore.createSession(user.getId(), token);
        
        auditLog.recordSuccessfulLogin(email);
        return AuthResult.success(token, user);
    }
}
```

### 3.6 Notification Service

**Responsibilities:**
- Email confirmations
- SMS alerts
- Push notifications
- Booking reminders

**Technology Stack:**
- Email: SendGrid / AWS SES
- SMS: Twilio / AWS SNS
- Push: Firebase Cloud Messaging
- Queue: RabbitMQ / AWS SQS

**Implementation:**
```java
@Service
public class NotificationService {
    
    @Async
    public void sendBookingConfirmation(Booking booking) {
        NotificationEvent event = NotificationEvent.builder()
            .type("BOOKING_CONFIRMATION")
            .userId(booking.getUserId())
            .bookingId(booking.getId())
            .build();
        
        // Send to queue for async processing
        messageQueue.publish("notifications", event);
    }
    
    @KafkaListener(topics = "notifications")
    public void processNotification(NotificationEvent event) {
        User user = userService.getUser(event.getUserId());
        Booking booking = bookingService.getBooking(event.getBookingId());
        
        // Send email
        emailService.send(EmailTemplate.builder()
            .to(user.getEmail())
            .template("booking-confirmation")
            .data(Map.of("booking", booking, "user", user))
            .build());
        
        // Send SMS if opted in
        if (user.isSmsEnabled()) {
            smsService.send(user.getPhone(), 
                "Booking confirmed: " + booking.getPnr());
        }
        
        // Send push notification
        if (user.isPushEnabled()) {
            pushService.send(user.getDeviceToken(),
                "Flight Booked", 
                "Your flight to " + booking.getDestination());
        }
    }
}
```

## 4. Database Design

### 4.1 Database Selection

**Primary Database: PostgreSQL**
- ACID compliance for bookings
- Strong consistency requirements
- Complex relational queries
- JSON support for flexible data

**Caching Layer: Redis**
- Search results caching
- Session management
- Rate limiting
- Real-time inventory counts

**Analytics: ClickHouse / BigQuery**
- Time-series data
- Complex analytical queries
- Large-scale data aggregation

### 4.2 Database Scaling Strategy

**Vertical Scaling:**
- Start with powerful single instance
- 32+ CPU cores, 128GB+ RAM
- NVMe SSDs for performance

**Horizontal Scaling:**
```
┌─────────────────────────────────┐
│      Application Layer          │
└────────────┬────────────────────┘
             │
┌────────────▼────────────────────┐
│    Connection Pool (PgBouncer)  │
└────────────┬────────────────────┘
             │
    ┌────────┴────────┐
    │                 │
┌───▼────┐      ┌────▼────┐
│ Master │◄────►│ Replica │
│  (RW)  │      │  (RO)   │
└────────┘      └─────────┘
                      │
                ┌─────▼────┐
                │ Replica  │
                │  (RO)    │
                └──────────┘
```

**Partitioning Strategy:**
```sql
-- Partition bookings by creation date
CREATE TABLE bookings (
    booking_id UUID,
    created_at TIMESTAMP,
    -- other fields
) PARTITION BY RANGE (created_at);

CREATE TABLE bookings_2026_01 PARTITION OF bookings
    FOR VALUES FROM ('2026-01-01') TO ('2026-02-01');

CREATE TABLE bookings_2026_02 PARTITION OF bookings
    FOR VALUES FROM ('2026-02-01') TO ('2026-03-01');
```

**Sharding Strategy:**
```
User-based sharding for user data:
- Shard key: user_id % num_shards
- Shard 1: Users 0-999999
- Shard 2: Users 1000000-1999999
- Shard 3: Users 2000000-2999999

Time-based sharding for bookings:
- Shard key: booking_date
- Shard 1: Historical data (> 1 year old)
- Shard 2: Recent data (< 1 year old)
- Shard 3: Active bookings
```

## 5. API Design

### 5.1 RESTful API Endpoints

```
Authentication:
POST   /api/v1/auth/register
POST   /api/v1/auth/login
POST   /api/v1/auth/refresh
POST   /api/v1/auth/logout

Search:
POST   /api/v1/flights/search
GET    /api/v1/flights/{flightId}
GET    /api/v1/flights/{flightId}/seats

Booking:
POST   /api/v1/bookings
GET    /api/v1/bookings/{bookingId}
GET    /api/v1/bookings/user/{userId}
PUT    /api/v1/bookings/{bookingId}/cancel
PUT    /api/v1/bookings/{bookingId}/modify

Payment:
POST   /api/v1/payments
GET    /api/v1/payments/{paymentId}
POST   /api/v1/payments/{paymentId}/refund

User:
GET    /api/v1/users/profile
PUT    /api/v1/users/profile
GET    /api/v1/users/bookings
```

### 5.2 API Versioning

- URL versioning: `/api/v1/`, `/api/v2/`
- Maintain backward compatibility for 2 versions
- Deprecation notices 6 months in advance

### 5.3 Rate Limiting

```java
@Configuration
public class RateLimitConfig {
    
    @Bean
    public RateLimiter searchRateLimiter() {
        return RateLimiter.create(
            100, // requests per minute
            Duration.ofMinutes(1),
            RedisRateLimiter.builder()
                .keyPrefix("search")
                .redisTemplate(redisTemplate)
                .build()
        );
    }
    
    @Bean
    public RateLimiter bookingRateLimiter() {
        return RateLimiter.create(
            10, // bookings per hour per user
            Duration.ofHours(1),
            RedisRateLimiter.builder()
                .keyPrefix("booking")
                .redisTemplate(redisTemplate)
                .build()
        );
    }
}
```

## 6. Infrastructure & Deployment

### 6.1 Cloud Architecture (AWS Example)

```
┌──────────────────────────────────────────────────────┐
│                   Route 53 (DNS)                     │
└────────────────────┬─────────────────────────────────┘
                     │
┌────────────────────▼─────────────────────────────────┐
│              CloudFront (CDN)                        │
└────────────────────┬─────────────────────────────────┘
                     │
┌────────────────────▼─────────────────────────────────┐
│         Application Load Balancer (ALB)              │
└────────────────────┬─────────────────────────────────┘
                     │
        ┌────────────┴────────────┐
        │                         │
┌───────▼────────┐       ┌───────▼────────┐
│  ECS Cluster   │       │  ECS Cluster   │
│  (AZ-1)        │       │  (AZ-2)        │
│                │       │                │
│ - Search Svc   │       │ - Search Svc   │
│ - Booking Svc  │       │ - Booking Svc  │
│ - User Svc     │       │ - User Svc     │
└────────────────┘       └────────────────┘
        │                         │
        └────────────┬────────────┘
                     │
┌────────────────────▼─────────────────────────────────┐
│              RDS PostgreSQL (Multi-AZ)               │
│              ElastiCache Redis (Cluster)             │
│              S3 (Static Assets, Backups)             │
└──────────────────────────────────────────────────────┘
```

### 6.2 Container Configuration

**Dockerfile Example:**
```dockerfile
FROM eclipse-temurin:17-jre-alpine

# Security: Run as non-root user
RUN addgroup -S appgroup && adduser -S appuser -G appgroup

WORKDIR /app

# Copy application
COPY target/booking-service.jar app.jar

# Health check
HEALTHCHECK --interval=30s --timeout=3s --start-period=40s \
  CMD wget -q -O - http://localhost:8080/actuator/health || exit 1

USER appuser

EXPOSE 8080

ENTRYPOINT ["java", \
  "-Xms512m", \
  "-Xmx2g", \
  "-XX:+UseG1GC", \
  "-XX:MaxGCPauseMillis=200", \
  "-jar", "app.jar"]
```

**Kubernetes Deployment:**
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: booking-service
spec:
  replicas: 3
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 1
      maxUnavailable: 0
  selector:
    matchLabels:
      app: booking-service
  template:
    metadata:
      labels:
        app: booking-service
    spec:
      containers:
      - name: booking-service
        image: booking-service:1.0.0
        ports:
        - containerPort: 8080
        env:
        - name: DB_HOST
          valueFrom:
            secretKeyRef:
              name: db-secrets
              key: host
        resources:
          requests:
            memory: "512Mi"
            cpu: "500m"
          limits:
            memory: "2Gi"
            cpu: "2000m"
        livenessProbe:
          httpGet:
            path: /actuator/health/liveness
            port: 8080
          initialDelaySeconds: 30
          periodSeconds: 10
        readinessProbe:
          httpGet:
            path: /actuator/health/readiness
            port: 8080
          initialDelaySeconds: 20
          periodSeconds: 5
---
apiVersion: v1
kind: Service
metadata:
  name: booking-service
spec:
  selector:
    app: booking-service
  ports:
  - port: 80
    targetPort: 8080
  type: ClusterIP
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: booking-service-hpa
spec:
  scaleTargetRef:
    apiVersion: apps/v1
    kind: Deployment
    name: booking-service
  minReplicas: 3
  maxReplicas: 20
  metrics:
  - type: Resource
    resource:
      name: cpu
      target:
        type: Utilization
        averageUtilization: 70
  - type: Resource
    resource:
      name: memory
      target:
        type: Utilization
        averageUtilization: 80
```

### 6.3 CI/CD Pipeline

```yaml
# .github/workflows/deploy.yml
name: Deploy to Production

on:
  push:
    branches: [main]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - name: Run unit tests
        run: ./gradlew test
      - name: Run integration tests
        run: ./gradlew integrationTest
      - name: Security scan
        run: ./gradlew dependencyCheckAnalyze
      
  build:
    needs: test
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - name: Build Docker image
        run: docker build -t booking-service:${{ github.sha }} .
      - name: Push to ECR
        run: |
          aws ecr get-login-password | docker login --username AWS --password-stdin $ECR_REGISTRY
          docker push booking-service:${{ github.sha }}
  
  deploy:
    needs: build
    runs-on: ubuntu-latest
    steps:
      - name: Deploy to ECS
        run: |
          aws ecs update-service --cluster production --service booking-service \
            --force-new-deployment
      - name: Wait for deployment
        run: aws ecs wait services-stable --cluster production --services booking-service
```

## 7. Monitoring & Observability

### 7.1 Metrics Collection

**Key Metrics:**
```
Business Metrics:
- Bookings per minute
- Conversion rate (searches → bookings)
- Average booking value
- Cancellation rate

Performance Metrics:
- API response time (p50, p95, p99)
- Database query time
- Cache hit ratio
- Error rate

Infrastructure Metrics:
- CPU utilization
- Memory usage
- Disk I/O
- Network throughput
```

**Prometheus Configuration:**
```yaml
global:
  scrape_interval: 15s
  evaluation_interval: 15s

scrape_configs:
  - job_name: 'booking-service'
    kubernetes_sd_configs:
      - role: pod
    relabel_configs:
      - source_labels: [__meta_kubernetes_pod_label_app]
        action: keep
        regex: booking-service
      - source_labels: [__meta_kubernetes_pod_ip]
        target_label: instance
```

### 7.2 Distributed Tracing

**OpenTelemetry Integration:**
```java
@Configuration
public class TracingConfig {
    
    @Bean
    public OpenTelemetry openTelemetry() {
        Resource resource = Resource.getDefault()
            .merge(Resource.create(
                Attributes.of(ResourceAttributes.SERVICE_NAME, "booking-service")));
        
        SdkTracerProvider tracerProvider = SdkTracerProvider.builder()
            .addSpanProcessor(BatchSpanProcessor.builder(
                JaegerGrpcSpanExporter.builder()
                    .setEndpoint("http://jaeger:14250")
                    .build()
            ).build())
            .setResource(resource)
            .build();
        
        return OpenTelemetrySdk.builder()
            .setTracerProvider(tracerProvider)
            .buildAndRegisterGlobal();
    }
}
```

### 7.3 Logging Strategy

```java
// Structured logging with correlation IDs
@Component
public class LoggingFilter extends OncePerRequestFilter {
    
    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) {
        String correlationId = request.getHeader("X-Correlation-ID");
        if (correlationId == null) {
            correlationId = UUID.randomUUID().toString();
        }
        
        MDC.put("correlationId", correlationId);
        MDC.put("userId", getUserId(request));
        
        try {
            logger.info("Request started", 
                Map.of("method", request.getMethod(),
                       "uri", request.getRequestURI()));
            
            filterChain.doFilter(request, response);
            
            logger.info("Request completed",
                Map.of("status", response.getStatus(),
                       "duration", getDuration()));
        } finally {
            MDC.clear();
        }
    }
}
```

**Log Aggregation:**
- ELK Stack (Elasticsearch, Logstash, Kibana)
- CloudWatch Logs
- Splunk

### 7.4 Alerting Rules

```yaml
groups:
  - name: booking_alerts
    interval: 30s
    rules:
      - alert: HighErrorRate
        expr: rate(http_requests_total{status=~"5.."}[5m]) > 0.05
        for: 5m
        labels:
          severity: critical
        annotations:
          summary: "High error rate detected"
          description: "Error rate is {{ $value }}%"
      
      - alert: HighResponseTime
        expr: histogram_quantile(0.95, http_request_duration_seconds) > 2
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "High response time"
          description: "P95 latency is {{ $value }}s"
      
      - alert: LowInventory
        expr: available_seats < 10
        for: 1h
        labels:
          severity: warning
        annotations:
          summary: "Low seat availability"
          description: "Only {{ $value }} seats remaining"
```

## 8. Security

### 8.1 Authentication & Authorization

```java
// JWT-based authentication
@Configuration
@EnableWebSecurity
public class SecurityConfig extends WebSecurityConfigurerAdapter {
    
    @Override
    protected void configure(HttpSecurity http) throws Exception {
        http
            .csrf().disable()
            .sessionManagement()
                .sessionCreationPolicy(SessionCreationPolicy.STATELESS)
            .and()
            .authorizeRequests()
                .antMatchers("/api/v1/auth/**").permitAll()
                .antMatchers("/api/v1/flights/search").permitAll()
                .antMatchers("/api/v1/bookings/**").authenticated()
                .antMatchers("/api/v1/admin/**").hasRole("ADMIN")
            .and()
            .addFilterBefore(jwtAuthenticationFilter(), 
                UsernamePasswordAuthenticationFilter.class);
    }
}
```

### 8.2 Data Encryption

```
Encryption at Rest:
- Database: AES-256 encryption
- S3 Buckets: Server-side encryption (SSE-S3/SSE-KMS)
- Backups: Encrypted snapshots

Encryption in Transit:
- TLS 1.3 for all API communications
- Certificate pinning for mobile apps
- VPN for internal service communication
```

### 8.3 PCI DSS Compliance

```
Requirements:
1. Never store full card numbers (use tokenization)
2. Encrypt cardholder data in transit
3. Implement strong access control
4. Regular security audits
5. Maintain audit logs
6. Regular vulnerability scans

Implementation:
- Use PCI-compliant payment gateway (Stripe, Braintree)
- Tokenize card data immediately
- Store only last 4 digits for reference
- Implement network segmentation
- Regular penetration testing
```

### 8.4 DDoS Protection

```
Layers of Protection:
1. CloudFlare / AWS Shield (L3/L4 DDoS)
2. WAF rules (L7 attacks)
3. Rate limiting (per IP, per user)
4. CAPTCHA for
***

***
