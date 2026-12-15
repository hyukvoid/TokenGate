package com.tokengate.gateway.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;

@Entity
@Table(name = "api_keys")
public class ApiKeyEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "key_hash", nullable = false, length = 64, columnDefinition = "CHAR(64)")
    private String keyHash;

    @Column(name = "key_prefix", nullable = false, length = 24)
    private String keyPrefix;

    @Column(name = "name", nullable = false, length = 100)
    private String name;

    @Column(name = "status", nullable = false, length = 20)
    private String status;

    @Column(name = "rpm_limit", nullable = false)
    private int rpmLimit;

    @Column(name = "tpm_limit", nullable = false)
    private int tpmLimit;

    @Column(name = "credit_balance_micros", nullable = false)
    private long creditBalanceMicros;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected ApiKeyEntity() {
    }

    public Long getId() {
        return id;
    }

    public String getKeyHash() {
        return keyHash;
    }

    public String getKeyPrefix() {
        return keyPrefix;
    }

    public String getName() {
        return name;
    }

    public String getStatus() {
        return status;
    }

    public int getRpmLimit() {
        return rpmLimit;
    }

    public int getTpmLimit() {
        return tpmLimit;
    }

    public long getCreditBalanceMicros() {
        return creditBalanceMicros;
    }

    public void deductCredit(long costMicros) {
        this.creditBalanceMicros -= costMicros;
        this.updatedAt = Instant.now();
    }

    public boolean isActive() {
        return "ACTIVE".equals(this.status);
    }
}
