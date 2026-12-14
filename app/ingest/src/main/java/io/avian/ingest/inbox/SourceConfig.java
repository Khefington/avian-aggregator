package io.avian.ingest.inbox;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;

/**
 * One watched subfolder of the inbox. Each file format is a SourceFormat value plus a
 * SourceHandler; taking files, transactions, crash recovery and Clears are handled the same way for
 * all of them, in FileIngester.
 */
public class SourceConfig {

  @NotEmpty
  @Pattern(regexp = "[A-Za-z0-9._-]+", message = "must be a plain directory name")
  private String subdirectory = "sightings";

  @NotNull private SourceFormat format = SourceFormat.SIGHTINGS_CSV;

  /** The file ending that marks a file as complete. Writers should write *.tmp, then rename it. */
  @NotEmpty private String fileSuffix = ".csv";

  /**
   * A file must be unchanged for this long (ms) before it is taken. Protects against writers that
   * can't rename.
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
  public SourceFormat getFormat() {
    return format;
  }

  @JsonProperty
  public void setFormat(SourceFormat format) {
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
