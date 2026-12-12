package io.avian.ingest;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

/**
 * One watched subdirectory of the inbox root.
 *
 * <p>Each format is an enum value plus a {@link SourceHandler}; the claim, transaction, recovery
 * and reset machinery in {@link FileIngester} is shared by all of them.
 */
public class SourceConfig {

  public enum Format {
    SIGHTINGS_CSV,
    CHECKLISTS_CSV,
    TELEMETRY_CSV
  }

  @NotEmpty
  @Pattern(regexp = "[A-Za-z0-9._-]+", message = "must be a plain directory name")
  private String subdirectory = "sightings";

  @NotNull private Format format = Format.SIGHTINGS_CSV;

  /** File suffix that marks a file as complete. Writers should write *.tmp, then rename. */
  @NotEmpty private String fileSuffix = ".csv";

  /**
   * A file must be unmodified for this long before it is claimed. Protects against writers that
   * can't rename (Windows Explorer copies into \\wsl$, scp without a temp name).
   */
  @jakarta.validation.constraints.Min(0) private long minFileAgeMs = 1000;

  @JsonProperty
  public long getMinFileAgeMs() {
    return minFileAgeMs;
  }

  @JsonProperty
  public void setMinFileAgeMs(long minFileAgeMs) {
    this.minFileAgeMs = minFileAgeMs;
  }

  @JsonProperty
  public String getSubdirectory() {
    return subdirectory;
  }

  @JsonProperty
  public void setSubdirectory(String subdirectory) {
    this.subdirectory = subdirectory;
  }

  @JsonProperty
  public Format getFormat() {
    return format;
  }

  @JsonProperty
  public void setFormat(Format format) {
    this.format = format;
  }

  @JsonProperty
  public String getFileSuffix() {
    return fileSuffix;
  }

  @JsonProperty
  public void setFileSuffix(String fileSuffix) {
    this.fileSuffix = fileSuffix;
  }
}
