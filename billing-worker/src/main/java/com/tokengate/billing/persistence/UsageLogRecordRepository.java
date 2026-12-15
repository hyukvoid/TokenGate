package com.tokengate.billing.persistence;

import org.springframework.data.jpa.repository.JpaRepository;

public interface UsageLogRecordRepository extends JpaRepository<UsageLogRecordEntity, Long> {
}
