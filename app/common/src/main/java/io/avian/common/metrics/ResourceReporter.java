package io.avian.common.metrics;

import io.avian.common.KafkaSettings;
import io.avian.common.Topics;
import io.avian.common.serde.JsonSerde;
import java.net.InetAddress;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sends this service's CPU and memory figures to avian.metrics every 2 seconds, keyed by service
 * and copy. Not sent in a transaction: if a sample is lost or sent twice, the top bar just shows
 * the previous figure a little longer.
 */
public final class ResourceReporter implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ResourceReporter.class);
  static final long PERIOD_MS = 2_000;

  private final KafkaSettings kafka;
  private final ResourceSampler sampler;
  private final String key;
  private final Serializer<ResourceSample> ser = JsonSerde.of(ResourceSample.class).serializer();
  private ScheduledExecutorService exec;
  private KafkaProducer<String, byte[]> producer;

  /**
   * @param instance which instance of the service this is; null means use the machine name (the
   *   container id under Swarm) plus the process id, so two copies on one development machine stay
   *   apart
   */
  public ResourceReporter(KafkaSettings kafka, String service, String instance) {
    String inst = instance == null || instance.isBlank()
        ? hostName() + "-" + ProcessHandle.current().pid() : instance;
    String node = System.getenv().getOrDefault("NODE_NAME", hostName());
    this.kafka = kafka;
    this.sampler = new ResourceSampler(service, inst, node);
    this.key = service + "/" + inst;
  }

  public void start() {
    Properties p = kafka.baseProperties();
    p.put(ProducerConfig.CLIENT_ID_CONFIG, "avian-metrics-" + key.replace('/', '-'));
    p.put(ProducerConfig.ACKS_CONFIG, "1");
    p.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "false");
    p.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    p.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
    producer = new KafkaProducer<>(kafka.withOverrides(p));
    sampler.sample(); // take a first reading so the next one can measure CPU use since now
    exec = Executors.newSingleThreadScheduledExecutor(r -> {
      Thread t = new Thread(r, "resource-reporter");
      t.setDaemon(true);
      return t;
    });
    exec.scheduleAtFixedRate(this::publish, PERIOD_MS, PERIOD_MS, TimeUnit.MILLISECONDS);
  }

  @Override
  public void close() {
    if (exec != null) {
      exec.shutdownNow();
    }
    if (producer != null) {
      producer.close(Duration.ofSeconds(2));
    }
  }

  private void publish() {
    try {
      ResourceSample s = sampler.sample();
      producer.send(new ProducerRecord<>(Topics.METRICS, key, ser.serialize(Topics.METRICS, s)));
    } catch (RuntimeException e) {
      LOG.debug("Resource sample not sent", e);
    }
  }

  private static String hostName() {
    try {
      return InetAddress.getLocalHost().getHostName();
    } catch (Exception e) {
      return "unknown";
    }
  }
}
