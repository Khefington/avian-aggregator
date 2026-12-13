package io.avian.ingest.scenario;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/** Auto-reset progress, shown alongside the run status. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record AutoResetStatus(int atSeconds, List<String> retainSpecies, Long resetId,
    Long resetAtMs, long stragglersSent, long filesBeforeReset, boolean oracleValid,
    String note) {}
