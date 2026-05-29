#pragma once
/**
 * quadtree.hpp
 * In-memory spatial index for real-time driver location lookups.
 *
 * Design goals:
 *  - Sub-millisecond range queries for up to 100k concurrent drivers
 *  - Fine-grained std::shared_mutex per node (shared reads, exclusive writes)
 *  - Lock-free traversal of internal nodes during read path
 *  - Safe concurrent inserts triggering dynamic node subdivision
 *
 * Coordinate system:
 *  All coordinates are in the local equirectangular projection (metres).
 *  See geospatial/projection.hpp for lat/lon → (x, y) conversion.
 */

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <vector>

namespace rideshare::spatial {

// ---------------------------------------------------------------------------
// Driver entity stored in leaf nodes
// ---------------------------------------------------------------------------
struct Driver {
    std::string driver_id;
    double      x;               // metres east of datum
    double      y;               // metres north of datum
    float       bearing;         // degrees 0-360
    float       speed_kph;
    int64_t     last_ping_epoch; // Unix milliseconds
};

// ---------------------------------------------------------------------------
// QuadTreeNode
// ---------------------------------------------------------------------------
class QuadTreeNode {
public:
    // Bounding box in projected metres
    const double x_min, x_max, y_min, y_max;

    // Leaf storage
    std::vector<Driver> drivers;

    // Child pointers (null while is_leaf == true)
    std::unique_ptr<QuadTreeNode> nw, ne, sw, se;

    // Fine-grained per-node lock
    // shared_lock  → concurrent reads (traversal + query)
    // unique_lock  → exclusive write (insert, subdivide)
    mutable std::shared_mutex node_mutex;

    // Leaf/internal state
    std::atomic<bool> is_leaf{true};

    // Max drivers before this leaf subdivides
    const size_t capacity;

    // -----------------------------------------------------------------------
    QuadTreeNode(double x_min, double x_max,
                 double y_min, double y_max,
                 size_t capacity = 32)
        : x_min(x_min), x_max(x_max),
          y_min(y_min), y_max(y_max),
          capacity(capacity) {}

    // No copy/move — shared_mutex is not movable
    QuadTreeNode(const QuadTreeNode&)            = delete;
    QuadTreeNode& operator=(const QuadTreeNode&) = delete;

    // -----------------------------------------------------------------------
    // Geometric predicates
    // -----------------------------------------------------------------------
    bool contains(double x, double y) const noexcept {
        return x >= x_min && x <= x_max && y >= y_min && y <= y_max;
    }

    /**
     * Returns true if this bounding box intersects the circle (cx, cy, r).
     * Uses the closest-point-on-AABB approach: find the closest point in the
     * rectangle to the circle centre and check the squared distance.
     */
    bool intersects_circle(double cx, double cy, double r) const noexcept {
        const double closest_x = std::max(x_min, std::min(cx, x_max));
        const double closest_y = std::max(y_min, std::min(cy, y_max));
        const double dx = cx - closest_x;
        const double dy = cy - closest_y;
        return (dx * dx + dy * dy) <= (r * r);
    }

    // -----------------------------------------------------------------------
    // Insert a driver coordinate update.
    //
    // Algorithm:
    //   1. Acquire shared lock; check bounds; bail if out of range.
    //   2. If internal node: release shared lock, recurse into children.
    //   3. If leaf node: upgrade to exclusive lock (double-check still leaf).
    //   4. Update existing entry or append new one.
    //   5. If over capacity: subdivide().
    // -----------------------------------------------------------------------
    bool insert(const Driver& driver) {
        {
            std::shared_lock<std::shared_mutex> rlock(node_mutex);
            if (!contains(driver.x, driver.y)) {
                return false;
            }
            if (!is_leaf.load(std::memory_order_acquire)) {
                // Internal node — release and recurse into children
                rlock.unlock();
                if (nw && nw->insert(driver)) return true;
                if (ne && ne->insert(driver)) return true;
                if (sw && sw->insert(driver)) return true;
                if (se && se->insert(driver)) return true;
                return false;
            }
            // Fall through: we're a leaf but still holding rlock
        }
        // Leaf path: acquire exclusive lock
        std::unique_lock<std::shared_mutex> wlock(node_mutex);

        // Double-check: another thread may have subdivided between lock release and re-acquire
        if (!is_leaf.load(std::memory_order_acquire)) {
            wlock.unlock();
            return insert(driver); // tail-recurse with updated state
        }

        // Update in-place if driver already exists in this leaf
        for (auto& d : drivers) {
            if (d.driver_id == driver.driver_id) {
                d.x              = driver.x;
                d.y              = driver.y;
                d.bearing        = driver.bearing;
                d.speed_kph      = driver.speed_kph;
                d.last_ping_epoch = driver.last_ping_epoch;
                return true;
            }
        }

        drivers.push_back(driver);

        if (drivers.size() > capacity) {
            subdivide(); // called while holding wlock
        }
        return true;
    }

    // -----------------------------------------------------------------------
    // Range query: collect all drivers within radius r of (cx, cy).
    //
    // Uses shared locks throughout — many concurrent range queries can proceed
    // simultaneously without blocking each other.
    // -----------------------------------------------------------------------
    void query_range(double cx, double cy, double r,
                     std::vector<Driver>& results) const {
        std::shared_lock<std::shared_mutex> rlock(node_mutex);

        if (!intersects_circle(cx, cy, r)) {
            return; // prune this branch
        }

        if (is_leaf.load(std::memory_order_acquire)) {
            const double r2 = r * r;
            for (const auto& d : drivers) {
                const double dx = d.x - cx;
                const double dy = d.y - cy;
                if ((dx * dx + dy * dy) <= r2) {
                    results.push_back(d);
                }
            }
            return;
        }

        // Internal node: recurse into all four children
        if (nw) nw->query_range(cx, cy, r, results);
        if (ne) ne->query_range(cx, cy, r, results);
        if (sw) sw->query_range(cx, cy, r, results);
        if (se) se->query_range(cx, cy, r, results);
    }

    // -----------------------------------------------------------------------
    // Remove a driver (e.g. on driver going offline)
    // -----------------------------------------------------------------------
    bool remove(const std::string& driver_id) {
        {
            std::shared_lock<std::shared_mutex> rlock(node_mutex);
            if (!is_leaf.load(std::memory_order_acquire)) {
                rlock.unlock();
                bool removed = false;
                if (nw) removed |= nw->remove(driver_id);
                if (ne) removed |= ne->remove(driver_id);
                if (sw) removed |= sw->remove(driver_id);
                if (se) removed |= se->remove(driver_id);
                return removed;
            }
        }
        std::unique_lock<std::shared_mutex> wlock(node_mutex);
        auto it = std::find_if(drivers.begin(), drivers.end(),
            [&driver_id](const Driver& d){ return d.driver_id == driver_id; });
        if (it != drivers.end()) {
            drivers.erase(it);
            return true;
        }
        return false;
    }

    // -----------------------------------------------------------------------
    // Rebuild this subtree from a snapshot (used during recovery).
    // -----------------------------------------------------------------------
    void rebuild(const std::vector<Driver>& snapshot) {
        for (const auto& d : snapshot) {
            insert(d);
        }
    }

private:
    // -----------------------------------------------------------------------
    // Subdivide this leaf into four children.
    // MUST be called while holding the exclusive write lock on this node.
    //
    // Fix vs original blueprint:
    //   Original set is_leaf = false AFTER moving child pointers in, but
    //   another thread observing is_leaf==true could enter the leaf path and
    //   read a partially initialised children array.
    //   Correct order:
    //     1. Build children off-line (no lock contention)
    //     2. Reallocate existing drivers into children
    //     3. Assign child pointers atomically
    //     4. Clear leaf storage
    //     5. Set is_leaf = false (release-store, so child ptr writes are visible)
    // -----------------------------------------------------------------------
    void subdivide() {
        const double x_mid = (x_min + x_max) / 2.0;
        const double y_mid = (y_min + y_max) / 2.0;

        // Step 1: build children off-line
        auto tmp_nw = std::make_unique<QuadTreeNode>(x_min, x_mid, y_mid, y_max, capacity);
        auto tmp_ne = std::make_unique<QuadTreeNode>(x_mid, x_max, y_mid, y_max, capacity);
        auto tmp_sw = std::make_unique<QuadTreeNode>(x_min, x_mid, y_min, y_mid, capacity);
        auto tmp_se = std::make_unique<QuadTreeNode>(x_mid, x_max, y_min, y_mid, capacity);

        // Step 2: place existing drivers into the correct child
        for (const auto& d : drivers) {
            if (tmp_nw->contains(d.x, d.y))      tmp_nw->drivers.push_back(d);
            else if (tmp_ne->contains(d.x, d.y)) tmp_ne->drivers.push_back(d);
            else if (tmp_sw->contains(d.x, d.y)) tmp_sw->drivers.push_back(d);
            else if (tmp_se->contains(d.x, d.y)) tmp_se->drivers.push_back(d);
        }

        // Step 3: assign child pointers
        nw = std::move(tmp_nw);
        ne = std::move(tmp_ne);
        sw = std::move(tmp_sw);
        se = std::move(tmp_se);

        // Step 4: clear leaf storage
        drivers.clear();
        drivers.shrink_to_fit();

        // Step 5: publish is_leaf = false with release semantics so that
        //         any thread doing acquire-load on is_leaf sees the fully
        //         initialised child pointers.
        is_leaf.store(false, std::memory_order_release);
    }
};

// ---------------------------------------------------------------------------
// QuadTree — top-level handle wrapping the root node.
// ---------------------------------------------------------------------------
class QuadTree {
public:
    explicit QuadTree(double x_min, double x_max,
                      double y_min, double y_max,
                      size_t leaf_capacity = 32)
        : root_(std::make_unique<QuadTreeNode>(
              x_min, x_max, y_min, y_max, leaf_capacity)) {}

    bool insert(const Driver& d)                       { return root_->insert(d); }
    bool remove(const std::string& driver_id)          { return root_->remove(driver_id); }
    void rebuild(const std::vector<Driver>& snapshot)  { root_->rebuild(snapshot); }

    std::vector<Driver> query_range(double cx, double cy, double radius_m) const {
        std::vector<Driver> results;
        results.reserve(64);
        root_->query_range(cx, cy, radius_m, results);
        return results;
    }

private:
    std::unique_ptr<QuadTreeNode> root_;
};

} // namespace rideshare::spatial
