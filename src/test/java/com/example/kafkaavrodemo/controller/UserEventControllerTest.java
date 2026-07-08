package com.example.kafkaavrodemo.controller;

import com.example.kafkaavrodemo.avro.EventType;
import com.example.kafkaavrodemo.avro.UserEvent;
import com.example.kafkaavrodemo.producer.UserEventProducer;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.web.servlet.MockMvc;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Test du controller REST SANS avoir besoin d'un vrai Kafka/Schema Registry
 * qui tournent : UserEventProducer est remplace par un mock (@MockBean).
 *
 * Objectif pedagogique : montrer qu'on peut tester la couche HTTP
 * independamment de l'infrastructure Kafka, en verifiant simplement que le
 * controller construit correctement l'objet Avro (UserEvent) et delegue
 * bien son envoi au producer.
 *
 * Pour un test d'INTEGRATION complet (avec un vrai broker Kafka embarque),
 * voir le README section "Aller plus loin : @EmbeddedKafka" qui explique
 * pourquoi ce n'est pas trivial avec Avro (il faut aussi mocker la Schema
 * Registry, par exemple avec MockSchemaRegistryClient).
 */
@WebMvcTest(UserEventController.class)
class UserEventControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private UserEventProducer userEventProducer;

    @Test
    void publishUserEvent_devraitRenvoyer201EtDelegueAuProducer() throws Exception {
        // Arrange : on simule une reponse Kafka reussie
        TopicPartition topicPartition = new TopicPartition("user-events", 0);
        RecordMetadata recordMetadata = new RecordMetadata(topicPartition, 0L, 0, 0L, 0, 0);
        SendResult<String, UserEvent> sendResult = new SendResult<>(null, recordMetadata);
        when(userEventProducer.send(any(UserEvent.class)))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        Map<String, String> body = new HashMap<>();
        body.put("userId", "u-123");
        body.put("email", "alice@example.com");
        body.put("eventType", "CREATED");
        body.put("phoneNumber", "+33612345678");

        // Act + Assert
        mockMvc.perform(post("/api/events/user")
                        .contentType("application/json")
                        .content(objectMapper.writeValueAsString(body)))
                .andExpect(status().isCreated());

        // Verifie que le controller a bien transforme la requete HTTP en
        // UserEvent Avro avec le bon type d'evenement, et l'a transmis au
        // producer.
        verify(userEventProducer).send(argThatEventTypeIsCreated());
    }

    private UserEvent argThatEventTypeIsCreated() {
        return org.mockito.ArgumentMatchers.argThat(event ->
                event != null && event.getEventType() == EventType.CREATED
                        && "u-123".equals(event.getUserId()));
    }
}
