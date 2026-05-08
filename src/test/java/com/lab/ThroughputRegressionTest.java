package com.lab;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class ThroughputRegressionTest {

    @Test
    void throughputRegressionTest() throws Exception {
        RecordProcessor processor = new RecordProcessor();
        List<String> data = IntStream.range(0, 1000)
                .mapToObj(i -> i + ",data-" + i + ",src")
                .collect(Collectors.toList());

        long start = System.currentTimeMillis();
        List<Record> results = processor.processAsync(data);
        long elapsed = System.currentTimeMillis() - start;

        assertFalse(results.isEmpty(), "processAsync must return non-empty results");
        assertTrue(elapsed < 3000L,
                "Regression: processAsync must complete 1000 records in under 3000ms, but took " + elapsed + "ms");
    }
}