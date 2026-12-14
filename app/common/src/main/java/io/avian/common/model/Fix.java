package io.avian.common.model;

/**
 * One GPS position reported by a tagged bird.
 *
 * @param tagId the tag, which means one individual bird. All of a bird's fixes share this key, so
 *   they stay in order.
 * @param species the bird's species, which is what a Clear's retained species are checked against
 * @param fixedAtMs when the tag recorded the position (ms since 1970)
 */
public record Fix(String tagId, String species, double lat, double lon, long fixedAtMs) {}
