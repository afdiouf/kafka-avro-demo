package com.example.kafkaavrodemo.controller;

import com.example.kafkaavrodemo.avro.EventType;
import com.example.kafkaavrodemo.avro.UserEvent;
import com.example.kafkaavrodemo.dto.CreateUserEventRequest;
import com.example.kafkaavrodemo.producer.UserEventProducer;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

/**
 * Controller REST permettant de declencher facilement l'envoi d'un
 * UserEvent sans avoir a ecrire de client Kafka : pratique pour tester
 * rapidement le producer avec curl/Postman.
 *
 * Exemple d'appel :
 *
 *   curl -X POST http://localhost:8090/api/events/user \
 *        -H "Content-Type: application/json" \
 *        -d '{"userId":"u-123","email":"alice@example.com","eventType":"CREATED","phoneNumber":"+33612345678"}'
 */
@RestController
@RequestMapping("/api/events")
public class UserEventController {

    private final UserEventProducer userEventProducer;

    public UserEventController(UserEventProducer userEventProducer) {
        this.userEventProducer = userEventProducer;
    }

    @PostMapping("/user")
    public ResponseEntity<Map<String, Object>> publishUserEvent(@Valid @RequestBody CreateUserEventRequest request)
            throws ExecutionException, InterruptedException {

        // Construction de l'objet Avro genere (UserEvent) via le builder
        // fourni automatiquement par avro-maven-plugin. Ce builder valide
        // au passage que tous les champs obligatoires sont renseignes.
        UserEvent event = UserEvent.newBuilder()
                .setEventId(UUID.randomUUID().toString())
                .setUserId(request.getUserId())
                .setEmail(request.getEmail())
                .setEventType(EventType.valueOf(request.getEventType().toUpperCase()))
                .setPhoneNumber(request.getPhoneNumber()) // peut etre null : champ optionnel v2
                .setTimestamp(Instant.now())
                .build();

        // .get() rend l'appel synchrone ici, uniquement pour renvoyer une
        // reponse HTTP claire (succes/echec) au client de test. Dans un
        // vrai service, on garderait plutot l'appel asynchrone (voir
        // UserEventProducer.send, qui retourne un CompletableFuture).
        var result = userEventProducer.send(event).get();

        return ResponseEntity.status(HttpStatus.CREATED).body(Map.of(
                "eventId", event.getEventId(),
                "topic", result.getRecordMetadata().topic(),
                "partition", result.getRecordMetadata().partition(),
                "offset", result.getRecordMetadata().offset()
        ));
    }
}
