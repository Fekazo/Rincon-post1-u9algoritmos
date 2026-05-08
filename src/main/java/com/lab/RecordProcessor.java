package com.lab;

import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

public class RecordProcessor {

    /** Etapa 1: Parse — CPU-bound ligero (O(n) del string) */
    public Record parse(String line) {
        String[] parts = line.split(",", -1);
        return new Record(parts[0], parts[1],
                Map.of("source", parts.length > 2 ? parts[2] : "unknown"));
    }

    /** Etapa 2: Enrich — simula I/O-bound (lookup externo) */
    public Record enrich(Record r) {
        try {
            Thread.sleep(0, 500_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        var enriched = new HashMap<>(r.metadata());
        enriched.put("region", resolveRegion(r.id()));
        return new Record(r.id(), r.rawData(),
                Collections.unmodifiableMap(enriched));
    }

    /** Etapa 3: Transform — CPU-bound pesado */
    public Record transform(Record r) {
        String transformed = r.rawData().chars()
                .filter(c -> c != ' ')
                .map(Character::toUpperCase)
                .collect(StringBuilder::new,
                        (sb, c) -> sb.append((char) c),
                        StringBuilder::append)
                .toString();
        return new Record(r.id(), transformed, r.metadata());
    }

    /** Etapa 4: Validate — CPU-bound ligero */
    public boolean validate(Record r) {
        return r.id() != null && !r.id().isBlank()
                && r.rawData() != null && r.rawData().length() >= 3;
    }

    /** Pipeline secuencial completo */
    public List<Record> processSequential(List<String> lines) {
        return lines.stream()
                .map(this::parse)
                .map(this::enrich)
                .map(this::transform)
                .filter(this::validate)
                .collect(Collectors.toList());
    }

    /** Pipeline con parallelStream */
    public List<Record> processParallelStream(List<String> lines) {
        return lines.parallelStream()
                .map(this::parse)
                .map(this::enrich)
                .map(this::transform)
                .filter(this::validate)
                .collect(Collectors.toList());
    }

    /** Pipeline con CompletableFuture (I/O-bound optimizado) */
    public List<Record> processAsync(List<String> lines) throws Exception {
        ExecutorService ioPool = Executors.newFixedThreadPool(
                Runtime.getRuntime().availableProcessors() * 4);
        try {
            List<CompletableFuture<Record>> futures = lines.stream()
                    .map(line -> CompletableFuture
                            .supplyAsync(() -> this.parse(line), ioPool)
                            .thenApplyAsync(this::enrich, ioPool)
                            .thenApply(this::transform)
                            .thenApply(r -> this.validate(r) ? r : null))
                    .collect(Collectors.toList());
            return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                    .thenApply(v -> futures.stream()
                            .map(CompletableFuture::join)
                            .filter(Objects::nonNull)
                            .collect(Collectors.toList()))
                    .get(30, TimeUnit.SECONDS);
        } finally {
            ioPool.shutdown();
        }
    }

    private String resolveRegion(String id) {
        return switch (id.charAt(0) % 3) {
            case 0 -> "us-east";
            case 1 -> "eu-west";
            default -> "ap-south";
        };
    }
}