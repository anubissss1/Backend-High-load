package com.example.tasktracker.core;

import java.time.Duration;

/** Minimal synchronized breaker: closed -> open -> single half-open probe. */
public final class CircuitBreaker {
    private final int threshold;
    private final long resetNanos;
    private int failures;
    private long openedAt;
    private boolean probing;

    public CircuitBreaker(int threshold,Duration reset){
        if(threshold<1||reset.isNegative())throw new IllegalArgumentException();
        this.threshold=threshold;this.resetNanos=reset.toNanos();
    }
    public synchronized boolean allow(){
        if(openedAt==0)return true;
        if(System.nanoTime()-openedAt<resetNanos||probing)return false;
        probing=true;return true;
    }
    public synchronized void success(){failures=0;openedAt=0;probing=false;}
    public synchronized void failure(){
        probing=false;failures++;
        if(failures>=threshold)openedAt=System.nanoTime();
    }
}
