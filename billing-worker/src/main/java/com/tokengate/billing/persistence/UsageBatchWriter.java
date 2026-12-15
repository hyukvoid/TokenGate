package com.tokengate.billing.persistence;

import com.tokengate.billing.model.UsageEventPayload;
import java.util.List;

public interface UsageBatchWriter {

    int persistBatchAndDeductCredits(List<UsageEventPayload> events);

    String modeName();
}
