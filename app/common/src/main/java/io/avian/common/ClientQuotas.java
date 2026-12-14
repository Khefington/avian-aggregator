package io.avian.common;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.quota.ClientQuotaAlteration;
import org.apache.kafka.common.quota.ClientQuotaEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Applies the optional network speed limits that Kafka enforces on every program connecting to it.
 */
final class ClientQuotas {
  private static final Logger LOG = LoggerFactory.getLogger(ClientQuotas.class);

  private ClientQuotas() {}

  /**
   * Sets the per-second limits for sending and receiving (bytes per second, per program). 0 removes
   * a limit. Applying the same limits twice changes nothing, so every service can safely do it at
   * startup.
   */
  static void apply(Admin admin, KafkaSettings settings)
      throws ExecutionException, InterruptedException {
    long produce = settings.getQuotaProducerBytesPerSec();
    long consume = settings.getQuotaConsumerBytesPerSec();
    ClientQuotaEntity anyClient =
        new ClientQuotaEntity(Collections.singletonMap(
            ClientQuotaEntity.CLIENT_ID, null));
    List<ClientQuotaAlteration.Op> ops = List.of(
        new ClientQuotaAlteration.Op("producer_byte_rate",
            produce > 0 ? (double) produce : null),
        new ClientQuotaAlteration.Op("consumer_byte_rate",
            consume > 0 ? (double) consume : null));
    admin.alterClientQuotas(List.of(
        new ClientQuotaAlteration(anyClient, ops))).all().get();
    if (produce > 0 || consume > 0) {
      LOG.info("Kafka client quotas (bytes/s per client, per broker): produce {}, fetch {}",
          produce > 0 ? produce : "unlimited", consume > 0 ? consume : "unlimited");
    }
  }
}
