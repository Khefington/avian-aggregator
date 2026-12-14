package io.avian.common.csv;

import java.util.Map;

/**
 * One data row: its position among the data rows (counting from 1), its line in the file, and its
 * values by column name.
 */
public record CsvRow(long dataIndex, long fileLine, Map<String, String> values) {}
