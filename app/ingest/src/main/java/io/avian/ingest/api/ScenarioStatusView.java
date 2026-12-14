package io.avian.ingest.api;

import io.avian.ingest.scenario.ScenarioStatus;

/**
 * The scenario run's status, plus how many files are still waiting in the inbox (in FILES mode).
 */
public record ScenarioStatusView(@com.fasterxml.jackson.annotation.JsonUnwrapped ScenarioStatus run,
    int inboxWaitingFiles, long sentFixes) {}
