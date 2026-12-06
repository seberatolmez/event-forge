package com.eventforge.notification.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.serializer.DeserializationException;

import com.eventforge.contracts.order.OrderCreated;
import com.eventforge.contracts.order.OrderCreatedPayload;

class NotificationKafkaConfigurationTest {

    private static final String DLQ_TOPIC = "notifications.dlq";

    private final Producer<String, Object> producer = mock(Producer.class);
    private final ProducerFactory<String, Object> producerFactory = mock(ProducerFactory.class);
    private final KafkaTemplate<String, Object> template = new KafkaTemplate<>(producerFactory);
    private final Consumer<?, ?> consumer = mock(Consumer.class);
    private final MessageListenerContainer container = mock(MessageListenerContainer.class);
    private CommonErrorHandler errorHandler;

    @BeforeEach
    void setUp() {
        when(producerFactory.copyWithConfigurationOverride(any())).thenReturn(producerFactory);
        when(producerFactory.createProducer()).thenReturn(producer);
        when(producer.send(any(ProducerRecord.class), any(Callback.class))).thenAnswer(invocation -> {
            invocation.<Callback>getArgument(1).onCompletion(
                    new RecordMetadata(new TopicPartition(DLQ_TOPIC, 0), 0L, 0L, 0L, 0L, 0, 0), null);
            return CompletableFuture.completedFuture(null);
        });
        errorHandler = new NotificationKafkaConfiguration()
                .notificationConsumerErrorHandler(template, DLQ_TOPIC, 10L, 3);
    }

    @Test
    void permanentFailureGoesStraightToDlqWithDiagnosticMetadata() {
        OrderCreated event = orderCreated();
        ConsumerRecord<String, Object> record = new ConsumerRecord<>(
                "orders", 0, 0L, event.getAggregateId().toString(), event);

        boolean handled = errorHandler.handleOne(
                new IllegalArgumentException("bad contract"), record, consumer, container);

        assertThat(handled).isTrue();
        ArgumentCaptor<ProducerRecord<String, Object>> captor = deadLetterRecordCaptor();
        verify(producer).send(captor.capture(), any(Callback.class));
        ProducerRecord<String, Object> dead = captor.getValue();
        assertThat(dead.topic()).isEqualTo(DLQ_TOPIC);
        assertThat(dead.value()).isSameAs(event);
        assertThat(header(dead, "eventId")).isEqualTo(event.getEventId().toString());
        assertThat(header(dead, "consumer")).isEqualTo("notification-service");
        assertThat(dead.headers().lastHeader("retryCount")).isNull();
    }

    @Test
    void transientFailureIsRetriedBoundedTimesThenDeadLettered() {
        OrderCreated event = orderCreated();
        ConsumerRecord<String, Object> record = new ConsumerRecord<>(
                "orders", 0, 0L, event.getAggregateId().toString(), event);
        RuntimeException transientFailure = new RuntimeException("db down");

        // 3 total attempts: two bounded retries, then the recoverer dead-letters the record.
        assertThat(errorHandler.handleOne(transientFailure, record, consumer, container)).isFalse();
        assertThat(errorHandler.handleOne(transientFailure, record, consumer, container)).isFalse();
        assertThat(errorHandler.handleOne(transientFailure, record, consumer, container)).isTrue();

        ArgumentCaptor<ProducerRecord<String, Object>> captor = deadLetterRecordCaptor();
        verify(producer).send(captor.capture(), any(Callback.class));
        assertThat(captor.getValue().topic()).isEqualTo(DLQ_TOPIC);
        assertThat(header(captor.getValue(), "consumer")).isEqualTo("notification-service");
    }

    @Test
    void retryMaxAttemptsBelowOneIsRejectedAtStartup() {
        assertThatThrownBy(() -> new NotificationKafkaConfiguration()
                .notificationConsumerErrorHandler(template, DLQ_TOPIC, 10L, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retry-max-attempts");
    }

    @Test
    void undeserializableRecordIsSkippedAndNotDeadLettered() {
        ConsumerRecord<String, Object> record = new ConsumerRecord<>("inventory", 0, 0L, "key", null);
        DeserializationException failure = new DeserializationException(
                "could not deserialize", new byte[0], false, null);

        boolean handled = errorHandler.handleOne(failure, record, consumer, container);

        assertThat(handled).isTrue();
        verify(producer, never()).send(any(ProducerRecord.class), any(Callback.class));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static ArgumentCaptor<ProducerRecord<String, Object>> deadLetterRecordCaptor() {
        return ArgumentCaptor.forClass((Class) ProducerRecord.class);
    }

    private static String header(ProducerRecord<String, Object> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }

    private static OrderCreated orderCreated() {
        UUID orderId = UUID.randomUUID();
        return OrderCreated.newBuilder()
                .setEventId(UUID.randomUUID())
                .setEventType("OrderCreated")
                .setEventVersion(2)
                .setOccurredAt(Instant.parse("2026-10-27T10:00:00.123Z"))
                .setAggregateType("Order")
                .setAggregateId(orderId)
                .setPayload(OrderCreatedPayload.newBuilder()
                        .setOrderId(orderId)
                        .setCustomerId(UUID.randomUUID())
                        .setTotalAmount(new BigDecimal("99.00"))
                        .setCurrency("USD")
                        .build())
                .build();
    }
}
