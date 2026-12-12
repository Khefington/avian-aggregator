package io.avian.common.model;

/**
 * Ingest progress for one claimed file, committed atomically with the sightings it covers.
 *
 * @param claimId unique id given to the file when an ingester claimed it
 * @param source source subdirectory, e.g. "sightings"
 * @param fileName original file name
 * @param resetGen reset generation the file was claimed under; every sighting from it carries this
 * @param linesCommitted data lines (excluding header) whose effects are committed
 * @param accepted cumulative accepted lines
 * @param rejected cumulative rejected lines
 * @param complete true once the whole file is committed
 * @param instanceId ingester instance that wrote this entry
 * @param updatedAtMs commit time, epoch millis
 */
public record LedgerEntry(
    String claimId,
    String source,
    String fileName,
    long resetGen,
    long linesCommitted,
    long accepted,
    long rejected,
    boolean complete,
    String instanceId,
    long updatedAtMs) {}
