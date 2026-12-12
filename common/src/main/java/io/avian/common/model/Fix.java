package io.avian.common.model;

/**
 * One GPS fix from a tagged bird (as a Movebank-style telemetry row would give it).
 *
 * @param tagId the tag (one individual bird); the partition key, so a bird's fixes stay in order
 * @param species the tagged bird's species: what a Clear's "keep species" applies to
 * @param fixedAtMs when the tag recorded the position, epoch millis
 */
public record Fix(String tagId, String species, double lat, double lon, long fixedAtMs) {}
