package io.avian.common.csv;

import java.util.Map;

/** A data row with its 1-based data-row index (header excluded) and physical file line. */
public record CsvRow(long dataIndex, long fileLine, Map<String, String> values) {}
