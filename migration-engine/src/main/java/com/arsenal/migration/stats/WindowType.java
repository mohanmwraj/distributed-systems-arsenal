package com.arsenal.migration.stats;

/** Event-time windowing for the statistics branch. */
public enum WindowType {
    /** Non-overlapping windows: each record counts once. */
    FIXED,
    /** Overlapping windows (size / period of them per record): smoother rolling metrics, more state. */
    SLIDING
}
