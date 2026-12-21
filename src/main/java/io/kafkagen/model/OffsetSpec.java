package io.kafkagen.model;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.TreeSet;

/**
 * Partition and offset selection rule used by {@code kafkagen dataset -o/--offset}.
 * Supports:
 * <ul>
 *   <li>{@code <partition>} — all offsets in that partition ({@link OffsetMode#ALL})</li>
 *   <li>{@code <partition>=<single>} — a single offset ({@link OffsetMode#SINGLE})</li>
 *   <li>{@code <partition>=<start>-<end>} — inclusive range ({@link OffsetMode#RANGE})</li>
 *   <li>{@code <partition>=<o1>,<o2>,...} — explicit list ({@link OffsetMode#LIST})</li>
 * </ul>
 */
public record OffsetSpec(
        int partition,
        OffsetMode mode,
        Long start,
        Long end,
        List<Long> offsets
) {
    public enum OffsetMode {
        ALL,
        SINGLE,
        RANGE,
        LIST
    }

    public OffsetSpec {
        if (partition < 0) {
            throw new KafkagenException(2, "Partition must be >= 0, got: " + partition);
        }
        Objects.requireNonNull(mode, "mode must not be null");
        switch (mode) {
            case ALL -> {
                start = null;
                end = null;
                offsets = List.of();
            }
            case SINGLE -> {
                if (start == null || start < 0) {
                    throw new KafkagenException(2, "Single offset must be >= 0, got: " + start);
                }
                end = start;
                offsets = List.of();
            }
            case RANGE -> {
                if (start == null || end == null || start < 0 || end < start) {
                    throw new KafkagenException(
                            2, "Invalid offset range: " + start + "-" + end + " (expected 0 <= start <= end)");
                }
                offsets = List.of();
            }
            case LIST -> {
                if (offsets == null || offsets.isEmpty()) {
                    throw new KafkagenException(2, "Offset list must not be empty for partition " + partition);
                }
                TreeSet<Long> sorted = new TreeSet<>();
                for (Long o : offsets) {
                    if (o == null || o < 0) {
                        throw new KafkagenException(2, "Offset list values must be >= 0, got: " + o);
                    }
                    sorted.add(o);
                }
                offsets = List.copyOf(new ArrayList<>(sorted));
                start = null;
                end = null;
            }
        }
    }

    public static OffsetSpec all(int partition) {
        return new OffsetSpec(partition, OffsetMode.ALL, null, null, List.of());
    }

    public static OffsetSpec single(int partition, long offset) {
        return new OffsetSpec(partition, OffsetMode.SINGLE, offset, offset, List.of());
    }

    public static OffsetSpec range(int partition, long start, long end) {
        return new OffsetSpec(partition, OffsetMode.RANGE, start, end, List.of());
    }

    public static OffsetSpec list(int partition, List<Long> offsets) {
        return new OffsetSpec(partition, OffsetMode.LIST, null, null, offsets);
    }

    /**
     * Parses a CLI offset specification such as {@code 3}, {@code 2=5}, {@code 0=0-10}, or {@code 1=8,10}.
     */
    public static OffsetSpec parse(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new KafkagenException(2, "Offset specification must not be empty.");
        }
        String trimmed = raw.trim();
        int eqIndex = trimmed.indexOf('=');
        if (eqIndex < 0) {
            return all(parseNonNegativeInt(trimmed, raw));
        }
        String partStr = trimmed.substring(0, eqIndex).trim();
        String expr = trimmed.substring(eqIndex + 1).trim();
        int partition = parseNonNegativeInt(partStr, raw);
        if (expr.isEmpty()) {
            return all(partition);
        }
        if (expr.contains(",")) {
            String[] parts = expr.split(",");
            List<Long> values = new ArrayList<>(parts.length);
            for (String p : parts) {
                values.add(parseNonNegativeLong(p.trim(), raw));
            }
            return list(partition, values);
        }
        int dashIndex = expr.indexOf('-');
        if (dashIndex >= 0) {
            if (expr.indexOf('-', dashIndex + 1) >= 0 || dashIndex == 0 || dashIndex == expr.length() - 1) {
                throw new KafkagenException(2, "Invalid offset range specification: '" + raw + "'");
            }
            long rangeStart = parseNonNegativeLong(expr.substring(0, dashIndex).trim(), raw);
            long rangeEnd = parseNonNegativeLong(expr.substring(dashIndex + 1).trim(), raw);
            return range(partition, rangeStart, rangeEnd);
        }
        return single(partition, parseNonNegativeLong(expr, raw));
    }

    /**
     * Returns {@code true} if the given offset is included by this rule.
     */
    public boolean matches(long offset) {
        return switch (mode) {
            case ALL -> offset >= 0;
            case SINGLE -> offset == start;
            case RANGE -> offset >= start && offset <= end;
            case LIST -> offsets.contains(offset);
        };
    }

    /**
     * Lowest offset that can match this spec, or empty for {@link OffsetMode#ALL}.
     */
    public OptionalLong minOffset() {
        return switch (mode) {
            case ALL -> OptionalLong.empty();
            case SINGLE, RANGE -> OptionalLong.of(start);
            case LIST -> OptionalLong.of(offsets.get(0));
        };
    }

    /**
     * Highest offset that can match this spec, or empty for {@link OffsetMode#ALL}.
     */
    public OptionalLong maxOffset() {
        return switch (mode) {
            case ALL -> OptionalLong.empty();
            case SINGLE -> OptionalLong.of(start);
            case RANGE -> OptionalLong.of(end);
            case LIST -> OptionalLong.of(offsets.get(offsets.size() - 1));
        };
    }

    private static int parseNonNegativeInt(String value, String raw) {
        try {
            int parsed = Integer.parseInt(value);
            if (parsed < 0) {
                throw new KafkagenException(2, "Partition must be >= 0 in offset spec: '" + raw + "'");
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new KafkagenException(2, "Invalid partition in offset spec: '" + raw + "'", e);
        }
    }

    private static long parseNonNegativeLong(String value, String raw) {
        try {
            long parsed = Long.parseLong(value);
            if (parsed < 0) {
                throw new KafkagenException(2, "Offset must be >= 0 in offset spec: '" + raw + "'");
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new KafkagenException(2, "Invalid offset value in offset spec: '" + raw + "'", e);
        }
    }
}
