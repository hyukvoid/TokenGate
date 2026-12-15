package com.tokengate.gateway.phase2;

import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
@Profile("phase2")
public class Phase2SchedulingConfig {
}
