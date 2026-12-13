package io.avian.ingest.api;

import io.avian.ingest.scenario.ScenarioStatus;

/** The run status plus what is still waiting in the inbox (FILES mode's part of the backlog). */
public record ScenarioStatusView(@com.fasterxml.jackson.annotation.JsonUnwrapped ScenarioStatus run,
    int inboxWaitingFiles, long sentFixes) {}
