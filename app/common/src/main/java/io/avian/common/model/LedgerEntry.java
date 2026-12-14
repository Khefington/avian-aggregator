package io.avian.common.model;

/**
 * How far the ingest service has got with one inbox file. Saved in the same transaction as the
 * records from that file, so after a crash the service carries on exactly where it left off.
 *
 * @param claimId a unique id given to the file when an ingest instance took it
 * @param source the inbox folder it came from, for example "sightings"
 * @param fileName the file's original name
 * @param resetGen the generation the file was taken in; every record from it is stamped with this
 *   generation
 * @param linesCommitted data lines (not counting the header) that have been fully sent
 * @param accepted lines accepted so far
 * @param rejected lines rejected so far
 * @param complete true once the whole file has been sent
 * @param instanceId which ingest instance wrote this entry
 * @param updatedAtMs when this entry was saved (ms since 1970)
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
