/**
 * test_quadtree.cpp
 * Unit tests for the in-memory QuadTree spatial index.
 * Build: g++ -std=c++20 -pthread -O2 test_quadtree.cpp -o test_quadtree
 */

#include "quadtree.hpp"
#include "projection.hpp"

#include <cassert>
#include <chrono>
#include <iostream>
#include <random>
#include <thread>
#include <vector>

using namespace rideshare::spatial;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
static Driver make_driver(const std::string& id, double x, double y) {
    return Driver{ id, x, y, 0.0f, 0.0f,
                   std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::system_clock::now().time_since_epoch()).count() };
}

// ---------------------------------------------------------------------------
// Test 1: Basic insert and query
// ---------------------------------------------------------------------------
void test_basic_insert_query() {
    QuadTree qt(-5000, 5000, -5000, 5000);

    qt.insert(make_driver("d1",    0,    0));
    qt.insert(make_driver("d2",  100,  100));
    qt.insert(make_driver("d3", 3000, 3000)); // far away

    auto results = qt.query_range(0, 0, 200.0);
    assert(results.size() == 2 && "Expected 2 drivers within 200m");

    results = qt.query_range(0, 0, 5000.0);
    assert(results.size() == 3 && "Expected all 3 drivers within 5km");

    std::cout << "[PASS] test_basic_insert_query\n";
}

// ---------------------------------------------------------------------------
// Test 2: Update existing driver position
// ---------------------------------------------------------------------------
void test_update_position() {
    QuadTree qt(-5000, 5000, -5000, 5000);
    qt.insert(make_driver("d1", 0, 0));

    // Move driver away
    qt.insert(make_driver("d1", 4000, 4000));

    auto near = qt.query_range(0, 0, 100.0);
    assert(near.empty() && "Driver should have moved away from origin");

    auto far = qt.query_range(4000, 4000, 100.0);
    assert(far.size() == 1 && "Driver should be at new position");

    std::cout << "[PASS] test_update_position\n";
}

// ---------------------------------------------------------------------------
// Test 3: Removal
// ---------------------------------------------------------------------------
void test_remove() {
    QuadTree qt(-5000, 5000, -5000, 5000);
    qt.insert(make_driver("d1", 0, 0));
    qt.insert(make_driver("d2", 50, 50));

    qt.remove("d1");
    auto results = qt.query_range(0, 0, 200.0);
    assert(results.size() == 1 && "Should have only d2 after removing d1");
    assert(results[0].driver_id == "d2");

    std::cout << "[PASS] test_remove\n";
}

// ---------------------------------------------------------------------------
// Test 4: Node subdivision triggers correctly
// ---------------------------------------------------------------------------
void test_subdivision() {
    // Capacity of 4 so we can trigger subdivide with few inserts
    QuadTreeNode root(-1000, 1000, -1000, 1000, /*capacity=*/4);

    for (int i = 0; i < 6; ++i) {
        Driver d;
        d.driver_id = "d" + std::to_string(i);
        d.x = static_cast<double>(i * 50);
        d.y = static_cast<double>(i * 50);
        d.last_ping_epoch = 0;
        root.insert(d);
    }

    // After 6 inserts with capacity=4, node should have subdivided
    assert(!root.is_leaf.load() && "Root should have subdivided");

    std::cout << "[PASS] test_subdivision\n";
}

// ---------------------------------------------------------------------------
// Test 5: Concurrent inserts (no crash, no data loss)
// ---------------------------------------------------------------------------
void test_concurrent_inserts() {
    QuadTree qt(-50000, 50000, -50000, 50000, /*leaf_capacity=*/64);

    constexpr int NUM_DRIVERS  = 1000;
    constexpr int NUM_THREADS  = 8;
    constexpr int PER_THREAD   = NUM_DRIVERS / NUM_THREADS;

    std::vector<std::thread> threads;
    threads.reserve(NUM_THREADS);

    for (int t = 0; t < NUM_THREADS; ++t) {
        threads.emplace_back([&, t] {
            std::mt19937 rng(t);
            std::uniform_real_distribution<double> dist(-40000, 40000);

            for (int i = 0; i < PER_THREAD; ++i) {
                const std::string id = "d" + std::to_string(t * PER_THREAD + i);
                qt.insert(make_driver(id, dist(rng), dist(rng)));
            }
        });
    }
    for (auto& th : threads) th.join();

    auto all = qt.query_range(0, 0, 70000.0);
    // With random positions across ±40000m, all should be inside ±57000m diagonal
    assert(all.size() == NUM_DRIVERS &&
           "All 1000 drivers should be retrievable after concurrent inserts");

    std::cout << "[PASS] test_concurrent_inserts\n";
}

// ---------------------------------------------------------------------------
// Test 6: Projection correctness
// ---------------------------------------------------------------------------
void test_projection_roundtrip() {
    const Datum datum = Datum::from_degrees(40.7128, -74.0060); // New York City

    // A point ~1km north of datum
    const double lat = 40.7218;
    const double lon = -74.0060;
    auto [x, y] = project(lat, lon, datum);

    // y should be approximately +1000 m (1 km north)
    assert(std::abs(y - 1000.0) < 5.0 && "North offset should be ~1000m");
    assert(std::abs(x)          < 5.0 && "Same longitude → x ≈ 0");

    // Round-trip
    auto [lat2, lon2] = unproject(x, y, datum);
    assert(std::abs(lat2 - lat) < 1e-8);
    assert(std::abs(lon2 - lon) < 1e-8);

    std::cout << "[PASS] test_projection_roundtrip\n";
}

// ---------------------------------------------------------------------------
// Test 7: Benchmark — 10,000 location/sec throughput target
// ---------------------------------------------------------------------------
void test_throughput_benchmark() {
    QuadTree qt(-50000, 50000, -50000, 50000, 64);

    // Pre-populate with 40,000 drivers
    std::mt19937 rng(42);
    std::uniform_real_distribution<double> dist(-45000, 45000);
    for (int i = 0; i < 40000; ++i) {
        qt.insert(make_driver("d" + std::to_string(i), dist(rng), dist(rng)));
    }

    // Measure throughput of range queries (simulates dispatch lookups)
    constexpr int QUERIES     = 10000;
    constexpr double RADIUS_M = 1500.0;

    const auto t0 = std::chrono::high_resolution_clock::now();
    size_t total_hits = 0;
    for (int i = 0; i < QUERIES; ++i) {
        auto results = qt.query_range(dist(rng), dist(rng), RADIUS_M);
        total_hits += results.size();
    }
    const auto t1 = std::chrono::high_resolution_clock::now();

    const double elapsed_ms =
        std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count() / 1000.0;
    const double qps = QUERIES / (elapsed_ms / 1000.0);

    std::cout << "[BENCH] " << QUERIES << " range queries in " << elapsed_ms << " ms"
              << " (" << static_cast<int>(qps) << " QPS, avg hits: "
              << total_hits / QUERIES << ")\n";

    // Baseline: should achieve at least 10,000 QPS single-threaded
    assert(qps > 10000.0 && "QuadTree range query must sustain > 10k QPS");
    std::cout << "[PASS] test_throughput_benchmark\n";
}

// ---------------------------------------------------------------------------
int main() {
    std::cout << "=== QuadTree Test Suite ===\n\n";
    test_basic_insert_query();
    test_update_position();
    test_remove();
    test_subdivision();
    test_concurrent_inserts();
    test_projection_roundtrip();
    test_throughput_benchmark();
    std::cout << "\n=== All tests passed ===\n";
    return 0;
}
