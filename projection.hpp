#pragma once
/**
 * projection.hpp
 * Local equirectangular projection for city-scale spatial indexing.
 *
 * Converts spherical (lat, lon) coordinates to flat (x, y) metres relative
 * to a configured municipal datum. Accurate to < 0.1 % error within a
 * 50 km radius of the datum — sufficient for a single metropolitan area.
 *
 * Reference: Snyder, J.P. (1987). Map Projections: A Working Manual. USGS.
 */

#include <cmath>
#include <stdexcept>

namespace rideshare::spatial {

constexpr double EARTH_RADIUS_M = 6'378'137.0; // WGS-84 semi-major axis
constexpr double DEG_TO_RAD     = M_PI / 180.0;
constexpr double RAD_TO_DEG     = 180.0 / M_PI;

// ---------------------------------------------------------------------------
// Datum: the geographic centre of the deployment city.
// Initialise once at service startup from configuration.
// ---------------------------------------------------------------------------
struct Datum {
    double lat_rad; // φ₀ in radians
    double lon_rad; // λ₀ in radians
    double cos_lat; // cos(φ₀) — precomputed for performance

    static Datum from_degrees(double lat_deg, double lon_deg) {
        Datum d;
        d.lat_rad = lat_deg * DEG_TO_RAD;
        d.lon_rad = lon_deg * DEG_TO_RAD;
        d.cos_lat = std::cos(d.lat_rad);
        return d;
    }
};

// ---------------------------------------------------------------------------
// Project spherical (lat, lon) degrees → local Cartesian (x, y) metres.
//
//   x = R · (λ − λ₀) · cos(φ₀)   [east-west offset in metres]
//   y = R · (φ − φ₀)              [north-south offset in metres]
// ---------------------------------------------------------------------------
struct CartesianPoint {
    double x; // metres east  (+) / west  (−) of datum
    double y; // metres north (+) / south (−) of datum
};

inline CartesianPoint project(double lat_deg, double lon_deg, const Datum& datum) {
    const double phi    = lat_deg * DEG_TO_RAD;
    const double lambda = lon_deg * DEG_TO_RAD;
    return {
        EARTH_RADIUS_M * (lambda - datum.lon_rad) * datum.cos_lat,
        EARTH_RADIUS_M * (phi    - datum.lat_rad)
    };
}

// ---------------------------------------------------------------------------
// Inverse projection: (x, y) metres → (lat, lon) degrees.
// ---------------------------------------------------------------------------
inline std::pair<double, double> unproject(double x, double y, const Datum& datum) {
    const double phi    = y / EARTH_RADIUS_M + datum.lat_rad;
    const double lambda = x / (EARTH_RADIUS_M * datum.cos_lat) + datum.lon_rad;
    return { phi * RAD_TO_DEG, lambda * RAD_TO_DEG };
}

// ---------------------------------------------------------------------------
// Euclidean distance between two projected points (metres).
// Appropriate for city-scale distances; use Haversine for long distances.
// ---------------------------------------------------------------------------
inline double euclidean_distance(double x1, double y1, double x2, double y2) noexcept {
    const double dx = x2 - x1;
    const double dy = y2 - y1;
    return std::sqrt(dx * dx + dy * dy);
}

// ---------------------------------------------------------------------------
// Compute the bounding box (in projected metres) that covers a radius search.
// Used to pre-filter candidate nodes before circle intersection testing.
// ---------------------------------------------------------------------------
struct BoundingBox {
    double x_min, x_max, y_min, y_max;
};

inline BoundingBox radius_bbox(double cx, double cy, double radius_m) noexcept {
    return { cx - radius_m, cx + radius_m, cy - radius_m, cy + radius_m };
}

// ---------------------------------------------------------------------------
// Convert a search radius from metres to degrees of latitude (approx).
// Useful when communicating search bounds to external APIs expecting deg.
// ---------------------------------------------------------------------------
inline double metres_to_lat_degrees(double metres) noexcept {
    return (metres / EARTH_RADIUS_M) * RAD_TO_DEG;
}

} // namespace rideshare::spatial
