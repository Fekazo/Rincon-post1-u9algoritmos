package com.lab;

import org.openjdk.jmh.annotations.*;

import java.util.List;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@State(Scope.Benchmark)
@BenchmarkMode({Mode.Throughput, Mode.AverageTime})
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 2)
@Fork(1)
public class PipelineBenchmark {

    @Param({"100", "1000", "5000"})
    private int recordCount;

    private List<String> data;
    private RecordProcessor processor;

    @Setup
    public void setup() {
        processor = new RecordProcessor();
        data = IntStream.range(0, recordCount)
                .mapToObj(i -> i + ",rawdata-" + i + ",src-" + (i % 5))
                .collect(Collectors.toList());
    }

    @Benchmark
    public List<Record> sequential() {
        return processor.processSequential(data);
    }

    @Benchmark
    public List<Record> parallelStream() {
        return processor.processParallelStream(data);
    }

    @Benchmark
    public List<Record> forkJoin() {
        ForkJoinPool pool = new ForkJoinPool(Runtime.getRuntime().availableProcessors());
        return pool.invoke(new RecordProcessorTask(data, processor));
    }
}