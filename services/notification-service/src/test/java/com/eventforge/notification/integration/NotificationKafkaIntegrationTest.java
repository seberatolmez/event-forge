package com.eventforge.notification.integration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin.NewTopics;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import com.eventforge.contracts.order.OrderCreated;
import com.eventforge.contracts.order.OrderCreatedPayload;
import com.eventforge.contracts.payment.PaymentCompleted;
import com.eventforge.contracts.payment.PaymentCompletedPayload;
import com.eventforge.notification.domain.Notification;
import com.eventforge.notification.domain.NotificationStatus;
import com.eventforge.notification.provider.MockNotificationProvider;
import com.eventforge.notification.repository.NotificationRepository;
import com.eventforge.notification.service.NotificationProcessor;

@SpringBootTest(properties = {
        "eventforge.notification.consumer.enabled=true",
        "eventforge.notification.consumer.group-id=notification-service-integration",
        "eventforge.notification.consumer.retry-backoff-ms=100",
        "spring.kafka.producer.key-serializer=org.apache.kafka.common.serialization.StringSerializer",
        "spring.kafka.producer.value-serializer=io.confluent.kafka.serializers.KafkaAvroSerializer",
        "spring.kafka.producer.properties[value.subject.name.strategy]=io.confluent.kafka.serializers.subject.TopicRecordNameStrategy"
})
@Import(NotificationKafkaIntegrationTest.KafkaTopicConfiguration.class)
@Testcontainers(disabledWithoutDocker = true)
class NotificationKafkaIntegrationTest {

    private static final String DLQ_TOPIC = "notifications.dlq";
    private static final Network KAFKA_NETWORK = Network.newNetwork();

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static final ConfluentKafkaContainer kafka = new ConfluentKafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.7.1"))
                    .withNetwork(KAFKA_NETWORK)
                    .withListener("kafka:19092");

    @Container
    static final GenericContainer<?> schemaRegistry = new GenericContainer<>(
            DockerImageName.parse("confluentinc/cp-schema-registry:7.7.1"))
                    .withNetwork(KAFKA_NETWORK)
                    .withNetworkAliases("schema-registry")
                    .withExposedPorts(8081)
                    .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                    .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
                    .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
                    .withEnv("SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR", "1")
                    .dependsOn(kafka)
                    .waitingFor(Wait.forHttp("/subjects").forPort(8081).forStatusCode(200))
                    .withStartupTimeout(Duration.ofMinutes(2));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.kafka.producer.properties[schema.registry.url]",
                NotificationKafkaIntegrationTest::schemaRegistryUrl);
        registry.add("spring.kafka.consumer.properties[schema.registry.url]",
                NotificationKafkaIntegrationTest::schemaRegistryUrl);
    }

    private static String schemaRegistryUrl() {
        return "http://" + schemaRegistry.getHost() + ":" + schemaRegistry.getMappedPort(8081);
    }

    @Autowired
    NotificationRepository notificationRepository;

    @Autowired
    KafkaTemplate<String, Object> kafkaTemplate;

    @Test
    void businessEventsCreateSentNotificationsIdempotently() {
        UUID orderId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        OrderCreated orderCreated = orderCreated(orderId, customerId);

        // not generated in this service: must be skipped without killing the consumer
        send("inventory", orderId.toString(), unknownInventoryReserved());
        send("orders", orderId.toString(), orderCreated);
        send("orders", orderId.toString(), orderCreated);
        send("payments", orderId.toString(), paymentCompleted(orderId));

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() -> {
            List<Notification> notifications = notificationRepository.findAll();
            assertThat(notifications).hasSize(2);
            Notification orderNotification = notifications.stream()
                    .filter(n -> n.getType().equals("OrderCreated"))
                    .findFirst().orElseThrow();
            assertThat(orderNotification.getEventId()).isEqualTo(orderCreated.getEventId());
            assertThat(orderNotification.getRecipient()).isEqualTo(customerId.toString());
            assertThat(orderNotification.getStatus()).isEqualTo(NotificationStatus.SENT);
            assertThat(notifications).anySatisfy(n -> {
                assertThat(n.getType()).isEqualTo("PaymentCompleted");
                assertThat(n.getRecipient()).isEqualTo(orderId.toString());
                assertThat(n.getStatus()).isEqualTo(NotificationStatus.SENT);
            });
        });

        // (c) the undeserializable record and the duplicate OrderCreated must not be dead-lettered
        assertThat(awaitRaw(DLQ_TOPIC, orderId, Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void permanentFailureGoesStraightToDlqAndConsumerKeepsProcessing() {
        UUID badOrderId = UUID.randomUUID();
        UUID goodOrderId = UUID.randomUUID();
        UUID customerId = UUID.randomUUID();
        OrderCreated bad = orderCreated(badOrderId, customerId, 99);
        OrderCreated good = orderCreated(goodOrderId, customerId);

        send("orders", badOrderId.toString(), bad);
        send("orders", goodOrderId.toString(), good);

        ConsumerRecord<String, byte[]> dead = awaitRaw(DLQ_TOPIC, badOrderId);
        assertThat(headerValue(dead, "eventId")).isEqualTo(bad.getEventId().toString());
        assertThat(headerValue(dead, "consumer")).isEqualTo("notification-service");
        assertThat(headerValue(dead, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo("orders");
        assertThat(dead.headers().lastHeader("retryCount")).isNull();

        await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                assertThat(eventIds()).contains(good.getEventId()));
        assertThat(eventIds()).doesNotContain(bad.getEventId());
    }

    @Test
    void transientFailureIsRetriedInPlaceThenProcessed() {
        UUID orderId = UUID.randomUUID();
        OrderCreated order = orderCreated(orderId, UUID.randomUUID());
        FlakyNotificationProcessor.FORCED_TRANSIENT_FAILURES.set(2);
        try {
            send("orders", orderId.toString(), order);

            await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                    assertThat(eventIds()).contains(order.getEventId()));
        } finally {
            FlakyNotificationProcessor.FORCED_TRANSIENT_FAILURES.set(0);
        }
        assertThat(awaitRaw(DLQ_TOPIC, orderId, Duration.ofSeconds(2))).isEmpty();
    }

    @Test
    void exhaustedTransientFailuresEndInDlq() {
        UUID orderId = UUID.randomUUID();
        OrderCreated order = orderCreated(orderId, UUID.randomUUID());
        FlakyNotificationProcessor.FORCED_TRANSIENT_FAILURES.set(1_000_000);
        try {
            send("orders", orderId.toString(), order);

            ConsumerRecord<String, byte[]> dead = awaitRaw(DLQ_TOPIC, orderId);
            assertThat(headerValue(dead, "eventId")).isEqualTo(order.getEventId().toString());
            assertThat(headerValue(dead, "consumer")).isEqualTo("notification-service");
            assertThat(headerValue(dead, KafkaHeaders.DLT_ORIGINAL_TOPIC)).isEqualTo("orders");
            assertThat(dead.headers().lastHeader("retryCount")).isNull();
        } finally {
            FlakyNotificationProcessor.FORCED_TRANSIENT_FAILURES.set(0);
        }
        assertThat(eventIds()).doesNotContain(order.getEventId());
    }

    private List<UUID> eventIds() {
        return notificationRepository.findAll().stream()
                .map(Notification::getEventId)
                .toList();
    }

    private Optional<ConsumerRecord<String, byte[]>> awaitRaw(String topic, UUID key, Duration timeout) {
        Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, "notification-raw-test-" + UUID.randomUUID());
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        try (KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(
                properties, new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(List.of(topic));
            long deadline = System.nanoTime() + timeout.toNanos();
            while (System.nanoTime() < deadline) {
                for (ConsumerRecord<String, byte[]> record : consumer.poll(Duration.ofMillis(250))) {
                    if (key.toString().equals(record.key())) {
                        return Optional.of(record);
                    }
                }
            }
        }
        return Optional.empty();
    }

    private ConsumerRecord<String, byte[]> awaitRaw(String topic, UUID key) {
        return awaitRaw(topic, key, Duration.ofSeconds(20)).orElseThrow();
    }

    private static String headerValue(ConsumerRecord<String, byte[]> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private void send(String topic, String key, Object event) {
        kafkaTemplate.send(topic, key, event);
    }

    private static GenericData.Record unknownInventoryReserved() {
        Schema schema = new Schema.Parser().parse("""
                {"type":"record","name":"InventoryReserved","namespace":"com.eventforge.contracts.inventory",
                 "fields":[{"name":"eventType","type":"string"}]}""");
        GenericData.Record record = new GenericData.Record(schema);
        record.put("eventType", "InventoryReserved");
        return record;
    }

    private static OrderCreated orderCreated(UUID orderId, UUID customerId) {
        return orderCreated(orderId, customerId, 2);
    }

    private static OrderCreated orderCreated(UUID orderId, UUID customerId, int eventVersion) {
        return OrderCreated.newBuilder()
                .setEventId(UUID.randomUUID())
                .setEventType("OrderCreated")
                .setEventVersion(eventVersion)
                .setOccurredAt(Instant.parse("2026-10-27T10:00:00.123Z"))
                .setAggregateType("Order")
                .setAggregateId(orderId)
                .setPayload(OrderCreatedPayload.newBuilder()
                        .setOrderId(orderId)
                        .setCustomerId(customerId)
                        .setTotalAmount(new BigDecimal("99.00"))
                        .setCurrency("USD")
                        .build())
                .build();
    }

    private static PaymentCompleted paymentCompleted(UUID orderId) {
        UUID paymentId = UUID.randomUUID();
        return PaymentCompleted.newBuilder()
                .setEventId(UUID.randomUUID())
                .setEventType("PaymentCompleted")
                .setEventVersion(1)
                .setOccurredAt(Instant.parse("2026-10-27T10:00:01.123Z"))
                .setAggregateType("Payment")
                .setAggregateId(paymentId)
                .setPayload(PaymentCompletedPayload.newBuilder()
                        .setPaymentId(paymentId)
                        .setOrderId(orderId)
                        .setAmount(new BigDecimal("99.00"))
                        .setCurrency("USD")
                        .setProviderReference("simulated-payment-123")
                        .build())
                .build();
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class KafkaTopicConfiguration {

        @Bean
        NewTopics notificationTopics() {
            return new NewTopics(
                    TopicBuilder.name("orders").build(),
                    TopicBuilder.name("payments").build(),
                    TopicBuilder.name("inventory").build(),
                    TopicBuilder.name(DLQ_TOPIC).build());
        }
    }

    /**
     * Delegates to the real processor; a static counter forces N transient failures of
     * {@link NotificationProcessor#processOrderCreated} so tests can drive the retry/DLQ paths.
     */
    static class FlakyNotificationProcessor extends NotificationProcessor {

        static final AtomicInteger FORCED_TRANSIENT_FAILURES = new AtomicInteger();

        FlakyNotificationProcessor(NotificationRepository repository, MockNotificationProvider provider) {
            super(repository, provider);
        }

        @Override
        public void processOrderCreated(OrderCreated event) {
            if (FORCED_TRANSIENT_FAILURES.getAndUpdate(count -> Math.max(0, count - 1)) > 0) {
                throw new RuntimeException("forced transient failure");
            }
            super.processOrderCreated(event);
        }
    }

    @TestConfiguration(proxyBeanMethods = false)
    static class FlakyProcessorConfiguration {

        @Bean
        @Primary
        NotificationProcessor flakyNotificationProcessor(
                NotificationRepository repository, MockNotificationProvider provider) {
            return new FlakyNotificationProcessor(repository, provider);
        }
    }
}
