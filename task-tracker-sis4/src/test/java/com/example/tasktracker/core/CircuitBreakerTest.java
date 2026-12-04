package com.example.tasktracker.core;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;

class CircuitBreakerTest {
    @Test void opensAtThresholdAndRecoversAfterCooldown()throws Exception {
        CircuitBreaker breaker=new CircuitBreaker(2,Duration.ofMillis(10));
        assertThat(breaker.allow()).isTrue();
        breaker.failure();assertThat(breaker.allow()).isTrue();
        breaker.failure();assertThat(breaker.allow()).isFalse();
        Thread.sleep(20);assertThat(breaker.allow()).isTrue();
        assertThat(breaker.allow()).isFalse();
        breaker.success();assertThat(breaker.allow()).isTrue();
    }
}
