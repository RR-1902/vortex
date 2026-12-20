package com.vortex.app.service;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Builds one Prometheus text-format (0.0.4) scrape body. Each metric name gets its {@code # HELP} and
 * {@code # TYPE} lines once, however many labelled samples follow.
 */
public final class PrometheusText {
    private final StringBuilder out = new StringBuilder(1024);
    private final Set<String> declared = new HashSet<>();

    public PrometheusText gauge(final String name, final String help, final double value) {
        return sample("gauge", name, help, Map.of(), value);
    }

    public PrometheusText gauge(final String name, final String help, final Map<String, String> labels,
                                final double value) {
        return sample("gauge", name, help, labels, value);
    }

    public PrometheusText counter(final String name, final String help, final double value) {
        return sample("counter", name, help, Map.of(), value);
    }

    public PrometheusText counter(final String name, final String help, final Map<String, String> labels,
                                  final double value) {
        return sample("counter", name, help, labels, value);
    }

    private PrometheusText sample(final String type, final String name, final String help,
                                  final Map<String, String> labels, final double value) {
        if (declared.add(name)) {
            out.append("# HELP ").append(name).append(' ').append(help.replace("\\", "\\\\").replace("\n", "\\n"))
                    .append('\n').append("# TYPE ").append(name).append(' ').append(type).append('\n');
        }
        out.append(name);
        if (!labels.isEmpty()) {
            out.append('{');
            boolean first = true;
            for (final Map.Entry<String, String> e : labels.entrySet()) {
                if (!first) {
                    out.append(',');
                }
                first = false;
                out.append(e.getKey()).append("=\"").append(escapeLabel(e.getValue())).append('"');
            }
            out.append('}');
        }
        out.append(' ').append(format(value)).append('\n');
        return this;
    }

    private static String escapeLabel(final String v) {
        return v.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }

    /** Whole numbers are written without a fraction or exponent, so offsets stay readable and exact. */
    static String format(final double value) {
        if (Double.isNaN(value)) {
            return "NaN";
        }
        if (value == Math.rint(value) && Math.abs(value) < 9.0e15) {
            return Long.toString((long) value);
        }
        return Double.toString(value);
    }

    public String render() {
        return out.toString();
    }
}
