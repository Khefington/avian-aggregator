package io.avian.ingest.scenario;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/** How the run's automatic Clear is going, shown next to the run's status. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record AutoResetStatus(int atSeconds, List<String> retainSpecies, Long resetId,
    Long resetAtMs, long stragglersSent, long filesBeforeReset, boolean oracleValid,
    String note) {}
