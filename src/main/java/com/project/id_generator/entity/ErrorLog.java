package com.project.id_generator.entity;

import  jakarta.persistence.*;
import lombok.Data;

import java.time.LocalDateTime;

@Entity
@Data
@Table(name="error_log")
public class ErrorLog {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private Long id;

    @Column(name = "source_trans_id")
    private String sourceTransId;

    @Column(name = "error_message")
    private String errorMessage;

    @Column(name = "raw_data", columnDefinition = "Text")
    private String rawData;

    @Column(name = "logged_at")
    private LocalDateTime loggedAt;

    @PrePersist
    protected void onCreate(){
        loggedAt = LocalDateTime.now();
    }
}

