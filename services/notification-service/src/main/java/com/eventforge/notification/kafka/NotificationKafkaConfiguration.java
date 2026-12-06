package com.eventforge.notification.kafka;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BiFunction;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DeserializationException;

import lombok.extern.slf4j.Slf4j;

import com.eventforge.contracts.inventory.InventoryReservationFailed;
import com.eventforge.contracts.order.OrderCreated;
import com.eventforge.contracts.payment.PaymentCompleted;
import com.eventforge.contracts.payment.PaymentFailed;

@Configuration(proxyBeanMethods = false)
@Slf4j
public class NotificationKafkaConfiguration {

    private static final String CONSUMER_NAME = "notification-service";

    // Deterministic failures: retrying can never succeed, so they go straight to the DLQ.
    private static final List<Class<? extends Exception>> PERMANENT_ERRORS = List.of(
            IllegalArgumentException.class);

    /**
     * No retry topic: the single listener covers three topics, so transient errors are retried in place with
     * bounded exponential backoff and then dead-lettered. Deserialization failures are skipped, never retried
     * and never dead-lettered.
     */
    @Bean
    CommonErrorHandler notificationConsumerErrorHandler(
            KafkaTemplate<String, Object> template,
            @Value("${eventforge.notification.consumer.dlq-topic}") String dlqTopic,
            @Value("${eventforge.notification.consumer.retry-backoff-ms}") long retryBackoffMs,
            @Value("${eventforge.notification.consumer.retry-max-attempts}") int retryMaxAttempts) {
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                recoverer(template, (record, e) -> new TopicPartition(dlqTopic, -1)),
                backOff(retryBackoffMs, retryMaxAttempts));
        // Must be set before addNotRetryableExceptions: setClassifications replaces the classifier.
        errorHandler.setClassifications(Map.of(DeserializationException.class, false), true);
        PERMANENT_ERRORS.forEach(errorHandler::addNotRetryableExceptions);
        // Records this service cannot deserialize (e.g. InventoryReserved, which it does not consume) are skipped.
        // manual acks: without this the recovered record's offset is only committed by the next successful ack
        errorHandler.setCommitRecovered(true);
        return errorHandler;
    }

    private static ExponentialBackOffWithMaxRetries backOff(long retryBackoffMs, int retryMaxAttempts) {
        if (retryMaxAttempts < 1) {
            throw new IllegalArgumentException("eventforge.notification.consumer.retry-max-attempts must be >= 1");
        }
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(retryMaxAttempts - 1);
        backOff.setInitialInterval(retryBackoffMs);
        backOff.setMultiplier(2.0);
        return backOff;
    }

    // Records that failed to deserialize would be republished as their original bytes, so they need a byte[]
    // template — but deserialization failures are skipped before any publishing happens.
    private static DeadLetterPublishingRecoverer recoverer(
            KafkaTemplate<String, Object> template,
            BiFunction<ConsumerRecord<?, ?>, Exception, TopicPartition> destination) {
        KafkaTemplate<String, Object> rawTemplate = new KafkaTemplate<>(
                template.getProducerFactory(),
                Map.of(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName()));
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, rawTemplate);
        templates.put(Object.class, template);
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(templates, destination) {
            @Override
            public void accept(ConsumerRecord<?, ?> record, Consumer<?, ?> consumer, Exception e) {
                if (isDeserialization(e)) {
                    log.warn("Skipping undeserializable record {}-{}@{}: {}",
                            record.topic(), record.partition(), record.offset(), e.getMessage());
                    return;
                }
                super.accept(record, consumer, e);
            }
        };
        recoverer.setHeadersFunction((record, e) -> {
            Headers headers = new RecordHeaders(record.headers().toArray());
            headers.add("consumer", CONSUMER_NAME.getBytes(StandardCharsets.UTF_8));
            UUID eventId = eventIdOf(record.value());
            if (eventId != null) {
                headers.add("eventId", eventId.toString().getBytes(StandardCharsets.UTF_8));
            }
            return headers;
        });
        return recoverer;
    }

    private static boolean isDeserialization(Throwable e) {
        return e != null && (e instanceof DeserializationException || isDeserialization(e.getCause()));
    }

    private static UUID eventIdOf(Object event) {
        if (event instanceof OrderCreated orderCreated) {
            return orderCreated.getEventId();
        }
        if (event instanceof PaymentCompleted completed) {
            return completed.getEventId();
        }
        if (event instanceof PaymentFailed failed) {
            return failed.getEventId();
        }
        if (event instanceof InventoryReservationFailed failed) {
            return failed.getEventId();
        }
        return null;
    }
}
