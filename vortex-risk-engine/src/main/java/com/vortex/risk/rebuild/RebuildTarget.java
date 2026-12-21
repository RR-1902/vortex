package com.vortex.risk.rebuild;

import java.util.List;
import java.util.Map;

/** Where a {@link RebuildPlan} is written: Redis ({@link RedisRebuildTarget}), or a fake in tests. */
public interface RebuildTarget {
    /**
     * What each of these writes would overwrite: for every write whose key (for a {@link RebuildPlan.HashFieldWrite},
     * whose hash field) exists already, its id and the value it holds now, rendered like
     * {@link RebuildPlan.Write#rendered()}. Writes that would create something new are absent.
     */
    Map<String, String> present(List<RebuildPlan.Write> writes);

    /**
     * Writes one batch. Each write replaces its key completely (a hash loses fields the plan does not have, a
     * string gets the plan's expiry or none), except a hash-field write, which sets its one field, and a
     * floor, which only raises. Writing the same batch twice leaves the same state as writing it once.
     */
    void apply(List<RebuildPlan.Write> batch);

    /** How many keys match {@code pattern} (a Redis glob), for the report. */
    long count(String pattern);
}
