package com.example.kafkaavrodemo.dto;

import jakarta.validation.constraints.Email;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * DTO (Data Transfer Object) recu par le controller REST.
 *
 * IMPORTANT : ce n'est PAS la classe Avro. On garde volontairement une
 * separation nette entre :
 *   - le contrat HTTP expose par notre API (ce DTO, qui peut evoluer
 *     librement selon les besoins du frontend/client REST),
 *   - le contrat Kafka/Avro (UserEvent), qui suit ses propres regles de
 *     compatibilite et de versionnage via la Schema Registry.
 * Melanger les deux couplerait fortement l'API REST au schema Kafka, ce
 * qui est une mauvaise pratique.
 */
public class CreateUserEventRequest {

    @NotBlank(message = "userId est obligatoire")
    private String userId;

    @NotBlank(message = "email est obligatoire")
    @Email(message = "email doit avoir un format valide")
    private String email;

    @NotNull(message = "eventType est obligatoire (CREATED, UPDATED ou DELETED)")
    private String eventType;

    /**
     * Champ optionnel, correspondant au champ Avro ajoute en v2
     * (phoneNumber). Peut etre null.
     */
    private String phoneNumber;

    public CreateUserEventRequest() {
    }

    public CreateUserEventRequest(String userId, String email, String eventType, String phoneNumber) {
        this.userId = userId;
        this.email = email;
        this.eventType = eventType;
        this.phoneNumber = phoneNumber;
    }

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getEmail() {
        return email;
    }

    public void setEmail(String email) {
        this.email = email;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getPhoneNumber() {
        return phoneNumber;
    }

    public void setPhoneNumber(String phoneNumber) {
        this.phoneNumber = phoneNumber;
    }
}
